use crate::{
    config::*,
    model::FeatureFlags,
    policy::{UaPolicy, UaTier},
    server::{Room, Server},
    wire::{self, pb},
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicI64, AtomicU16, Ordering},
    },
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::Notify,
    time::{Instant as TokioInstant, timeout, timeout_at},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        protocol::{
            CloseFrame,
            frame::{
                Frame,
                coding::{CloseCode, Data, OpCode},
            },
        },
    },
};

#[derive(Default)]
pub(crate) struct Identity {
    pub id: String,
    pub username: String,
    pub token: String,
    pub room: Weak<Room>,
    pub pending: Weak<Room>,
    pub affiliation_started: bool,
    pub capabilities_set: bool,
}

pub struct QueuedPong {
    pub payload: pb::PongPayload,
    pub request_id: u64,
}
#[derive(Default)]
pub struct OutboundQueue {
    pub messages: VecDeque<Bytes>,
    pub pongs: VecDeque<QueuedPong>,
    pub queued_bytes: usize,
    last_sync: Option<Instant>,
    pub(crate) close: Option<(u16, &'static str)>,
}

pub struct Client {
    pub connection_id: u64,
    pub source: String,
    pub tier: UaTier,
    pub policy: Arc<UaPolicy>,
    pub(crate) identity: RwLock<Identity>,
    pub outbound: Mutex<OutboundQueue>,
    pub notify: Notify,
    pub abort: Notify,
    closed: AtomicBool,
    pub(crate) aborted: AtomicBool,
    pub(crate) framed: AtomicBool,
    peer_closed: AtomicBool,
    compression: AtomicBool,
    features: AtomicU16,
    pub rtt_ms: AtomicI64,
    pub last_ping_sent: AtomicI64,
    /// Puente BitChord: el broadcast del núcleo debe entregarle frames JSON
    /// en lugar de tramas Protobuf.
    pub(crate) is_bitchord: AtomicBool,
    /// Puente Mochy (l2g): mismo tratamiento que BitChord — frames JSON
    /// en el socket, no tramas Protobuf del núcleo.
    pub(crate) is_mochy: AtomicBool,
    /// Espectador Mochy (spectate): recibe broadcasts sin asiento y sus
    /// frames de control rebotan con error `spectator` (ronda 20).
    pub(crate) is_mochy_spectator: AtomicBool,
    /// Último `pos` Mochy aceptado (rate-limit de relay, ronda 20).
    mochy_last_pos: Mutex<Option<Instant>>,
    /// Instante en que este cliente ocupó un asiento vía REST sin socket
    /// (BitChord). Si nunca abre el WebSocket (`framed` sigue en falso), el
    /// asiento expira tras `REST_SEAT_TTL` (ver lifecycle).
    rest_seat_since: Mutex<Option<Instant>>,
}
impl Client {
    pub fn new(
        connection_id: u64,
        id: String,
        source: String,
        policy: Arc<UaPolicy>,
        tier: UaTier,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection_id,
            source,
            tier,
            policy,
            identity: RwLock::new(Identity {
                id,
                ..Identity::default()
            }),
            outbound: Mutex::default(),
            notify: Notify::new(),
            abort: Notify::new(),
            closed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            framed: AtomicBool::new(false),
            peer_closed: AtomicBool::new(false),
            compression: AtomicBool::new(true),
            features: AtomicU16::new(0),
            rtt_ms: AtomicI64::new(0),
            last_ping_sent: AtomicI64::new(0),
            is_bitchord: AtomicBool::new(false),
            is_mochy: AtomicBool::new(false),
            is_mochy_spectator: AtomicBool::new(false),
            mochy_last_pos: Mutex::new(None),
            rest_seat_since: Mutex::new(None),
        })
    }
    pub fn id(&self) -> String {
        self.identity.read().id.clone()
    }
    pub fn username(&self) -> String {
        self.identity.read().username.clone()
    }
    pub fn room(&self) -> Option<Arc<Room>> {
        self.identity.read().room.upgrade()
    }
    pub fn pending_room(&self) -> Option<Arc<Room>> {
        self.identity.read().pending.upgrade()
    }
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub fn compression(&self) -> bool {
        self.compression.load(Ordering::Relaxed)
    }
    pub fn is_bitchord(&self) -> bool {
        self.is_bitchord.load(Ordering::Relaxed)
    }
    pub(crate) fn mark_bitchord(&self) {
        self.is_bitchord.store(true, Ordering::Relaxed);
    }
    /// Puente Mochy (l2g): frames JSON en su socket.
    pub fn is_mochy(&self) -> bool {
        self.is_mochy.load(Ordering::Relaxed)
    }
    pub(crate) fn mark_mochy(&self) {
        self.is_mochy.store(true, Ordering::Relaxed);
    }
    pub fn is_mochy_spectator(&self) -> bool {
        self.is_mochy_spectator.load(Ordering::Relaxed)
    }
    pub(crate) fn mark_mochy_spectator(&self, spectator: bool) {
        self.is_mochy_spectator.store(spectator, Ordering::Relaxed);
    }
    /// Cara para la gracia nativa (ronda 21): solo cuenta si el socket
    /// llegó a conectarse (`framed`); un asiento REST sin socket conserva
    /// la gracia del núcleo como ventana de claim.
    pub(crate) fn session_face(&self) -> &'static str {
        if !self.framed.load(Ordering::Relaxed) {
            ""
        } else if self.is_bitchord() {
            "bitchord"
        } else if self.is_mochy() {
            "mochy"
        } else {
            ""
        }
    }
    /// Rate-limit del relay `pos` Mochy: un frame aceptado cada
    /// `interval`; el resto se descarta en silencio (sin error, para no
    /// amplificar la ráfaga con respuestas).
    pub(crate) fn mochy_pos_allowed(&self, interval: std::time::Duration) -> bool {
        let now = Instant::now();
        let mut last = self.mochy_last_pos.lock();
        if last.is_some_and(|at| now.duration_since(at) < interval) {
            return false;
        }
        *last = Some(now);
        true
    }
    /// Extrae los errores Protobuf del núcleo encolados para este
    /// cliente (los adaptadores JSON los traducen a su frame `error`;
    /// antes se perdían o `take_message` se comía los frames JSON que
    /// hubiera delante). Conserva el resto de la cola intacta.
    pub(crate) fn take_core_errors(&self) -> Vec<(String, String)> {
        let mut queue = self.outbound.lock();
        let mut errors = Vec::new();
        let mut kept = VecDeque::new();
        while let Some(frame) = queue.messages.pop_front() {
            // Frame texto JSON (0x81) de un adaptador: se conserva.
            if frame.first() == Some(&0x81) {
                kept.push_back(frame);
                continue;
            }
            let payload = if self.framed.load(Ordering::Relaxed) {
                let header = crate::websocket::header_len(&frame);
                frame.slice(header.min(frame.len())..)
            } else {
                frame.clone()
            };
            match wire::decode_request(payload) {
                Ok(decoded) if decoded.msg_type == MSG_TYPE_ERROR => {
                    if let Ok(e) = decoded.decode_payload::<pb::ErrorPayload>() {
                        errors.push((e.code, e.message));
                    }
                    let header = crate::websocket::header_len(&frame);
                    queue.queued_bytes = queue
                        .queued_bytes
                        .saturating_sub(frame.len().saturating_sub(header));
                }
                // Otro Protobuf para un socket JSON: indigerible, fuera.
                _ if self.is_mochy() || self.is_bitchord() => {
                    let header = crate::websocket::header_len(&frame);
                    queue.queued_bytes = queue
                        .queued_bytes
                        .saturating_sub(frame.len().saturating_sub(header));
                }
                _ => kept.push_back(frame),
            }
        }
        queue.messages = kept;
        errors
    }
    /// Saca el siguiente frame de salida descontando sus bytes de la
    /// contabilidad (los bucles JSON lo usan para que `queued_bytes`
    /// no crezca sin bajar, ronda 20).
    pub(crate) fn pop_outbound(&self) -> Option<Bytes> {
        let mut queue = self.outbound.lock();
        let frame = queue.messages.pop_front()?;
        let header = crate::websocket::header_len(&frame);
        queue.queued_bytes = queue
            .queued_bytes
            .saturating_sub(frame.len().saturating_sub(header));
        Some(frame)
    }
    /// Marca/renueva el inicio del TTL de asiento REST sin socket.
    pub(crate) fn mark_rest_seat(&self) {
        *self.rest_seat_since.lock() = Some(Instant::now());
    }
    /// ¿Asiento REST que nunca abrió socket y ya superó el TTL?
    pub(crate) fn rest_seat_expired(&self, now: Instant, ttl: std::time::Duration) -> bool {
        !self.framed.load(Ordering::Relaxed)
            && self
                .rest_seat_since
                .lock()
                .is_some_and(|since| now.duration_since(since) >= ttl)
    }
    pub fn can_host(&self) -> bool {
        self.tier == UaTier::Allow && !self.is_closed()
    }
    pub fn has_feature(&self, flag: FeatureFlags) -> bool {
        self.features.load(Ordering::Relaxed) & flag.bits() != 0
    }
    pub(crate) fn configure(&self, compression: bool, features: FeatureFlags) {
        self.compression.store(compression, Ordering::Relaxed);
        self.features.store(features.bits(), Ordering::Relaxed);
    }
    /// Encola una trama JSON ya construida (ronda 21, común a BitChord
    /// y Mochy): cuenta frames Y bytes, desaloja frames superseded
    /// (state/members/queue/pos/next/suggestions/pong) para hacer hueco
    /// y, si ni así cabe, aborta al consumidor lento para que reconecte
    /// y resincronice — un evento crítico nunca se pierde en silencio.
    /// Los efímeros (`pos`/`pong`) se descartan sin cerrar.
    pub(crate) fn enqueue_json_frame(&self, frame: Bytes, payload_len: usize, kind: &str) -> bool {
        let ephemeral = matches!(kind, "pos" | "pong");
        let mut queue = self.outbound.lock();
        if self.is_closed() {
            return false;
        }
        let fits = |queue: &OutboundQueue, kept: usize| {
            queue.messages.len() + kept < SEND_QUEUE_CAPACITY
                && queue.queued_bytes.saturating_add(payload_len) <= MAX_SEND_QUEUE_BYTES
        };
        if !fits(&queue, 0) && !ephemeral {
            let mut kept = VecDeque::new();
            while let Some(old) = queue.messages.pop_front() {
                let header = crate::websocket::header_len(&old);
                let body = &old[header.min(old.len())..];
                let old_kind = serde_json::from_slice::<serde_json::Value>(body)
                    .ok()
                    .and_then(|v| {
                        v["t"]
                            .as_str()
                            .or_else(|| v["type"].as_str())
                            .map(str::to_owned)
                    })
                    .unwrap_or_default();
                let superseded = matches!(
                    old_kind.as_str(),
                    "pos" | "state" | "members" | "queue" | "next" | "suggestions" | "pong"
                );
                if superseded && !fits(&queue, kept.len() + 1) {
                    queue.queued_bytes = queue.queued_bytes.saturating_sub(body.len());
                } else {
                    kept.push_back(old);
                }
            }
            queue.messages = kept;
        }
        if !fits(&queue, 0) {
            if ephemeral {
                return false;
            }
            self.closed.store(true, Ordering::Release);
            self.aborted.store(true, Ordering::Release);
            drop(queue);
            self.abort.notify_one();
            self.notify.notify_one();
            return false;
        }
        queue.queued_bytes += payload_len;
        queue.messages.push_back(frame);
        drop(queue);
        self.notify.notify_one();
        true
    }
    pub fn enqueue(&self, data: Bytes) -> bool {
        let payload_len = data.len();
        let data = if self.framed.load(Ordering::Relaxed) {
            crate::websocket::frame(&data)
        } else {
            data
        };
        self.enqueue_data(data, payload_len)
    }
    fn enqueue_frame(&self, frame: Bytes) -> bool {
        let header = crate::websocket::header_len(&frame);
        let payload_len = frame.len() - header;
        let data = if self.framed.load(Ordering::Relaxed) {
            frame
        } else {
            frame.slice(header..)
        };
        self.enqueue_data(data, payload_len)
    }
    fn enqueue_data(&self, data: Bytes, payload_len: usize) -> bool {
        let mut queue = self.outbound.lock();
        if self.is_closed() {
            return false;
        }
        if queue.messages.len() >= SEND_QUEUE_CAPACITY
            || queue.queued_bytes.saturating_add(payload_len) > MAX_SEND_QUEUE_BYTES
        {
            self.closed.store(true, Ordering::Release);
            self.aborted.store(true, Ordering::Release);
            drop(queue);
            self.abort.notify_one();
            self.notify.notify_one();
            return false;
        }
        queue.queued_bytes += payload_len;
        queue.messages.push_back(data);
        drop(queue);
        self.notify.notify_one();
        true
    }
    pub fn send_payload(&self, kind: &str, payload: impl AsRef<[u8]>, request_id: u64) -> bool {
        self.enqueue(wire::encode_envelope(
            kind,
            payload,
            request_id,
            self.compression(),
        ))
    }
    pub fn send<M: prost::Message>(&self, kind: &str, payload: &M, request_id: u64) -> bool {
        self.send_payload(kind, payload.encode_to_vec(), request_id)
    }
    pub fn queue_pong(&self, payload: pb::PongPayload, request_id: u64) {
        let mut queue = self.outbound.lock();
        if !self.is_closed() && queue.pongs.len() < PONG_QUEUE_CAPACITY {
            queue.pongs.push_back(QueuedPong {
                payload,
                request_id,
            });
        }
        drop(queue);
        self.notify.notify_one();
    }
    pub fn allow_sync_response(&self, now: Instant) -> bool {
        let mut queue = self.outbound.lock();
        if self.is_closed()
            || queue.messages.len() >= SEND_QUEUE_CAPACITY
            || queue
                .last_sync
                .is_some_and(|last| now.duration_since(last) < SYNC_RESPONSE_INTERVAL)
        {
            return false;
        }
        queue.last_sync = Some(now);
        true
    }
    pub fn close(&self, code: u16, reason: &'static str) {
        let mut queue = self.outbound.lock();
        if !self.closed.swap(true, Ordering::AcqRel) {
            queue.close = Some((code, reason));
        }
        drop(queue);
        self.notify.notify_one();
    }
    pub fn hard_close(&self) {
        self.close(0, "");
        self.aborted.store(true, Ordering::Release);
        self.abort.notify_one();
        self.notify.notify_one();
    }
    pub fn take_message(&self) -> Option<Bytes> {
        let mut queue = self.outbound.lock();
        let data = queue.messages.pop_front()?;
        let data = if self.framed.load(Ordering::Relaxed) {
            let header = crate::websocket::header_len(&data);
            data.slice(header..)
        } else {
            data
        };
        queue.queued_bytes -= data.len();
        Some(data)
    }
    pub fn take_pong(&self, server: &Server) -> Option<Bytes> {
        let mut pong = self.outbound.lock().pongs.pop_front()?;
        pong.payload.server_send_time = server.now_ms();
        Some(wire::encode_envelope(
            MSG_TYPE_PONG,
            wire::encode_pong(&pong.payload),
            pong.request_id,
            self.compression(),
        ))
    }
}

/// Limitador deslizante para frames JSON (ronda 21): BitChord 30
/// frames/s y 25 controles/s (paridad Go); Mochy controles 25/s sobre
/// su burst de 80/5 s. El aviso `rate_limited` sale una vez por ventana.
pub(crate) struct SlidingRateLimiter {
    events: VecDeque<Instant>,
    limit: usize,
    window: std::time::Duration,
    notified: bool,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RateDecision {
    Allowed,
    Rejected,
    RejectedNotify,
}
impl SlidingRateLimiter {
    pub(crate) fn new(limit: usize, window: std::time::Duration) -> Self {
        Self {
            events: VecDeque::new(),
            limit,
            window,
            notified: false,
        }
    }
    pub(crate) fn accept(&mut self, now: Instant) -> RateDecision {
        while self
            .events
            .front()
            .is_some_and(|at| now.duration_since(*at) >= self.window)
        {
            self.events.pop_front();
        }
        if self.events.len() >= self.limit {
            if self.notified {
                RateDecision::Rejected
            } else {
                self.notified = true;
                RateDecision::RejectedNotify
            }
        } else {
            if self.events.is_empty() {
                self.notified = false;
            }
            self.events.push_back(now);
            RateDecision::Allowed
        }
    }
}

#[derive(Default)]
pub(crate) struct RateWindow {
    start: Option<Instant>,
    count: usize,
    pub(crate) notified: bool,
}
impl RateWindow {
    pub(crate) fn accept(&mut self, now: Instant) -> bool {
        if self
            .start
            .is_none_or(|start| now.duration_since(start) >= MESSAGE_RATE_WINDOW)
        {
            self.start = Some(now);
            self.count = 0;
            self.notified = false;
        }
        if self.count >= MAX_MESSAGES_PER_WINDOW {
            return false;
        }
        self.count += 1;
        true
    }
}

pub async fn run_connection<S>(server: Arc<Server>, client: Arc<Client>, socket: WebSocketStream<S>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = socket.split();
    let writer_server = server.clone();
    let writer_client = client.clone();
    let mut writer = tokio::spawn(async move {
        let client = writer_client;
        let mut next_ping = TokioInstant::now() + PING_INTERVAL;
        let mut pending = 0usize;
        loop {
            if client.aborted.load(Ordering::Acquire) {
                break;
            }
            if client.peer_closed.load(Ordering::Acquire) {
                let _ = timeout(WRITE_TIMEOUT, sink.flush()).await;
                break;
            }
            // Every regular frame yields to all queued clock samples and due control pings.
            let message = if let Some(data) = client.take_pong(&writer_server) {
                Some(Message::Binary(data))
            } else if TokioInstant::now() >= next_ping {
                next_ping = TokioInstant::now() + PING_INTERVAL;
                client
                    .last_ping_sent
                    .store(writer_server.now_ms(), Ordering::Relaxed);
                Some(Message::Ping(Bytes::new()))
            } else {
                client.take_message().map(Message::Binary)
            };
            if let Some(message) = message {
                let written = timeout(WRITE_TIMEOUT, async {
                    if let Message::Binary(data) = &message
                        && data.len() > 32 * 1024
                    {
                        // Fragment large snapshots to respect the bounded transport write buffer.
                        for offset in (0..data.len()).step_by(32 * 1024) {
                            let end = (offset + 32 * 1024).min(data.len());
                            let opcode = if offset == 0 {
                                Data::Binary
                            } else {
                                Data::Continue
                            };
                            sink.feed(Message::Frame(Frame::message(
                                data.slice(offset..end),
                                OpCode::Data(opcode),
                                end == data.len(),
                            )))
                            .await?;
                        }
                    } else {
                        sink.feed(message).await?;
                    }
                    Ok::<_, tokio_tungstenite::tungstenite::Error>(())
                })
                .await;
                if !matches!(written, Ok(Ok(()))) {
                    break;
                }
                pending += 1;
                let empty = {
                    let queue = client.outbound.lock();
                    queue.messages.is_empty() && queue.pongs.is_empty()
                };
                if empty || pending >= 32 {
                    if !matches!(timeout(WRITE_TIMEOUT, sink.flush()).await, Ok(Ok(()))) {
                        break;
                    }
                    pending = 0;
                }
                continue;
            }
            if client.is_closed() {
                let close = client.outbound.lock().close;
                let frame = close.and_then(|(code, reason)| {
                    (code != 0).then(|| CloseFrame {
                        code: CloseCode::from(code),
                        reason: reason.into(),
                    })
                });
                let _ = timeout(WRITE_TIMEOUT, sink.send(Message::Close(frame))).await;
                break;
            }
            tokio::select! { biased;
                _ = client.abort.notified() => break,
                _ = client.notify.notified() => {},
                _ = tokio::time::sleep_until(next_ping) => {},
            }
            // Reading a peer control ping schedules Tungstenite's automatic pong.
            if !matches!(timeout(WRITE_TIMEOUT, sink.flush()).await, Ok(Ok(()))) {
                break;
            }
        }
        client.hard_close();
    });
    let mut deadline = TokioInstant::now() + READ_TIMEOUT;
    let mut rate = RateWindow::default();
    loop {
        let next = tokio::select! { biased;
            _ = client.abort.notified() => break,
            next = timeout_at(deadline, stream.next()) => next,
        };
        let received_at = server.now_ms();
        let message = match next {
            Ok(Some(Ok(message))) => message,
            _ => break,
        };
        match message {
            Message::Binary(data) => {
                if !rate.accept(Instant::now()) {
                    if !rate.notified {
                        rate.notified = true;
                        client.send(
                            MSG_TYPE_ERROR,
                            &pb::ErrorPayload {
                                code: "rate_limited".into(),
                                message: "Too many messages".into(),
                            },
                            0,
                        );
                    }
                    continue;
                }
                deadline = TokioInstant::now() + READ_TIMEOUT;
                server.handle_message(&client, data, received_at).await;
            }
            Message::Text(data) => {
                if !rate.accept(Instant::now()) {
                    if !rate.notified {
                        rate.notified = true;
                        client.send(
                            MSG_TYPE_ERROR,
                            &pb::ErrorPayload {
                                code: "rate_limited".into(),
                                message: "Too many messages".into(),
                            },
                            0,
                        );
                    }
                    continue;
                }
                deadline = TokioInstant::now() + READ_TIMEOUT;
                server
                    .handle_message(
                        &client,
                        Bytes::copy_from_slice(data.as_bytes()),
                        received_at,
                    )
                    .await;
            }
            Message::Pong(_) => {
                let sent = client.last_ping_sent.load(Ordering::Relaxed);
                if sent > 0 {
                    client
                        .rtt_ms
                        .store(received_at.saturating_sub(sent).max(1), Ordering::Relaxed);
                }
                deadline = TokioInstant::now() + READ_TIMEOUT;
            }
            Message::Ping(_) => {
                client.notify.notify_one();
            }
            Message::Close(_) => {
                client.peer_closed.store(true, Ordering::Release);
                client.notify.notify_one();
                let _ = timeout(WRITE_TIMEOUT, &mut writer).await;
                break;
            }
            Message::Frame(_) => {}
        }
    }
    client.hard_close();
    server.remove_client(&client).await;
    writer.abort();
    if !writer.is_finished() {
        let _ = writer.await;
    }
}

pub fn broadcast_with(clients: &[Arc<Client>], kind: &str, encode: impl Fn(&Client) -> Bytes) {
    // Mensajes del núcleo con homólogo JSON en BitChord o Mochy: se entregan
    // como frames `members` a los sockets de esos adaptadores. BitChord lo
    // hace translate_membership_broadcast; Mochy tiene su broadcast propio
    // (ronda 12: antes solo BitChord recibía la lista — con un invitado de
    // otro protocolo, la sala seguía mostrando al anfitrión solitario).
    if kind == crate::config::MSG_TYPE_USER_JOINED
        || kind == crate::config::MSG_TYPE_USER_LEFT
        || kind == crate::config::MSG_TYPE_USER_DISCONNECTED
        || kind == crate::config::MSG_TYPE_USER_RECONNECTED
        || kind == crate::config::MSG_TYPE_HOST_CHANGED
    {
        crate::bitchord_api::translate_membership_broadcast(clients, kind);
        if let Some(room) = clients.iter().find_map(|c| c.room()) {
            crate::mochy_api::broadcast_mochy_members_from_server_time(&room);
        }
    }
    let mut variants: Vec<(bool, UaTier, &str, Bytes)> = Vec::new();
    for client in clients {
        // Los sockets BitChord y Mochy reciben frames JSON de su adaptador,
        // no tramas Protobuf del núcleo (el runner de cada protocolo solo
        // escribe texto 0x81; una trama binaria encolada se descarta y solo
        // ocupaba la cola de salida).
        if client.is_bitchord() || client.is_mochy() {
            continue;
        }
        let title = if matches!(client.tier, UaTier::Advert | UaTier::Rickroll) {
            client.policy.advert_title.as_str()
        } else {
            ""
        };
        let compression = client.compression();
        let data = if let Some((_, _, _, data)) = variants
            .iter()
            .find(|(c, t, a, _)| *c == compression && *t == client.tier && *a == title)
        {
            data.clone()
        } else {
            let data = crate::websocket::frame(&wire::encode_envelope(
                kind,
                encode(client),
                0,
                compression,
            ));
            variants.push((compression, client.tier, title, data.clone()));
            data
        };
        client.enqueue_frame(data);
    }
}
pub fn broadcast<M: prost::Message>(clients: &[Arc<Client>], kind: &str, payload: &M) {
    let payload: Bytes = payload.encode_to_vec().into();
    broadcast_with(clients, kind, |_| payload.clone());
}

#[cfg(test)]
mod tests_ronda21 {
    use super::*;
    use crate::policy::{UaPolicy, UaTier};

    fn json_client() -> Arc<Client> {
        let client = Client::new(
            1,
            "user".into(),
            String::new(),
            Arc::new(UaPolicy::default()),
            UaTier::Allow,
        );
        client.framed.store(true, Ordering::Relaxed);
        client.mark_bitchord();
        client
    }

    fn frame(kind: &str) -> (Bytes, usize) {
        let json = serde_json::json!({"type": kind, "x": 1}).to_string();
        let mut out = bytes::BytesMut::new();
        out.extend_from_slice(&[0x81, json.len() as u8]);
        out.extend_from_slice(json.as_bytes());
        (out.freeze(), json.len())
    }

    #[test]
    fn queued_bytes_sube_al_encolar_y_baja_al_pop() {
        let client = json_client();
        let (f, len) = frame("state");
        assert!(client.enqueue_json_frame(f, len, "state"));
        assert_eq!(client.outbound.lock().queued_bytes, len);
        assert!(client.pop_outbound().is_some());
        assert_eq!(client.outbound.lock().queued_bytes, 0);
    }

    #[test]
    fn critico_sin_hueco_aborta_en_vez_de_perderse() {
        let client = json_client();
        for _ in 0..SEND_QUEUE_CAPACITY {
            let (f, len) = frame("bye");
            assert!(client.enqueue_json_frame(f, len, "bye"));
        }
        // Efímero con la cola llena: se descarta sin cerrar.
        let (f, len) = frame("pos");
        assert!(!client.enqueue_json_frame(f, len, "pos"));
        assert!(!client.is_closed());
        // Crítico sin superseded que desalojar: aborta para resincronizar.
        let (f, len) = frame("bye");
        assert!(!client.enqueue_json_frame(f, len, "bye"));
        assert!(client.is_closed());
        assert!(client.aborted.load(Ordering::Acquire));
    }

    #[test]
    fn limitador_deslizante_avisa_una_vez_por_ventana() {
        let mut limiter = SlidingRateLimiter::new(3, std::time::Duration::from_secs(1));
        let now = Instant::now();
        for _ in 0..3 {
            assert_eq!(limiter.accept(now), RateDecision::Allowed);
        }
        assert_eq!(limiter.accept(now), RateDecision::RejectedNotify);
        assert_eq!(limiter.accept(now), RateDecision::Rejected);
        let later = now + std::time::Duration::from_millis(1001);
        assert_eq!(limiter.accept(later), RateDecision::Allowed);
    }
}
