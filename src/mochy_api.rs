//! Adaptador del protocolo Mochy «listen 2gather» (l2g v1: REST + WebSocket
//! JSON) sobre el núcleo agnóstico de salas de metroserver.
//!
//! Mochy (github.com/realidkroo/Mochy-Music) saca su audio mayoritario de
//! YouTube Music — como Metrolist — y su protocolo de salas es JSON puro:
//! `POST /l2g/rooms` crea, `GET /l2g/rooms/{code}` da la info previa al WS
//! y `/l2g/rooms/{code}/ws` habla `hello/welcome/members/state/…` (la app
//! antepone `/l2g` al servidor elegido y comparte códigos de 6). El estado
//! canónico sigue viviendo en `Server`/`RoomInner`, igual que con los
//! protocolos Metrolist y BitChord; este módulo solo traduce:
//!
//! * `hello` (con `hostKey` → anfitrión; con `memberId` → rejoin; sin nada
//!   → invitado directo: l2g no tiene banner de aprobación).
//! * `play` + `ready` → cambio de pista del núcleo con barrera de arranque
//!   sincronizado: `start` con `atServerMs = now + StartLeadMs`.
//! * `state` → PLAY/PAUSE/SEEK del núcleo; `suggest` → sugerencia nativa
//!   (el anfitrión Metrolist/BitChord la aprueba desde su protocolo);
//!   `kick/transfer/end/leave` → equivalentes nativos del núcleo.
//!
//! Reglas de concurrencia idénticas a las del resto de adaptadores: ninguna
//! guarda de registro o de estado interno cruza un punto de espera, y el
//! orden de locks es gate → registro → estado interno → cola de salida.

use crate::{
    client::Client,
    codes::{is_valid_code, normalize_code, resolve_alias},
    config::*,
    model::*,
    server::{HostFace, Room, Server},
    wire::{self, pb},
};
use bytes::Bytes;
use http::{Request, Response, StatusCode, header};
use http_body_util::Full;
use prost::Message;
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

type Body = Full<Bytes>;

// --------------------------- Constantes Mochy ----------------------------

/// Versión del protocolo l2g que habla este adaptador (TogetherServers.kt).
pub const MOCHY_PROTOCOL_VERSION: i64 = 1;
/// Tope de miembros por sala l2g (`ServerHealth.maxRoomSize` del cliente).
pub const MOCHY_MAX_ROOM_SIZE: i64 = 6;
/// Anticipo del instante de arranque común tras la barrera (`StartLeadMs`
/// de `LocalRoom`, la referencia de protocolo del propio Mochy).
pub const MOCHY_START_LEAD_MS: i64 = 700;
/// Techo de la barrera de arranque: a los 6 s arranca aunque falte alguien
/// (`BarrierMs` de `LocalRoom`).
pub const MOCHY_BARRIER_MS: u64 = 6_000;
/// Ficha máxima de un mensaje WS l2g (`MaxMessage` de `LocalRoom`).
pub const MOCHY_MAX_MESSAGE_BYTES: usize = 16_384;
/// Ráfaga máxima por ventana de 5 s (`BurstLimit` de `LocalRoom`).
pub const MOCHY_BURST_LIMIT: usize = 80;

/// Extensión de sala para el protocolo Mochy l2g (viva solo cuando la sala
/// nació por su REST, como el resto de extensiones de protocolo): tamaño
/// pedido, modo roomBased, password de sala, hostKey rotatorio y asientos.
#[derive(Clone, Debug)]
pub struct MochyRoomExt {
    pub size: i64,
    pub room_based: bool,
    pub password: String,
    pub host_key: String,
    pub seats: Vec<Option<String>>,
    /// Metadatos de presentación (avatar/handle) por memberId, tal como los
    /// trae el `hello` (Mochy solo los envía en salas locales; si llegan,
    /// los members del `welcome`/`members` los muestran).
    pub avatars: HashMap<String, (String, String)>,
    /// Barrera de arranque: invitados que aún no han respondido `ready`
    /// al `load` de la pista actual (memberId → instante del envío).
    pub pending_ready: HashMap<String, i64>,
    /// Instantante de arranque común (`atServerMs`) de la pista actual, si
    /// la barrera lo fijó — el `state` l2g lo lleva como `at` para que la
    /// app calcule la posición con el reloj del servidor.
    pub start_at: Option<i64>,
}

// ------------------------------ REST /l2g --------------------------------

/// Lee el cuerpo JSON de una petición REST l2g (tope de 16 KiB).
async fn read_mochy_body(
    request: &mut Request<hyper::body::Incoming>,
) -> Result<Bytes, Response<Body>> {
    use crate::bitchord_api::LimitedBodyError;
    match crate::bitchord_api::read_limited_body(request, MOCHY_MAX_MESSAGE_BYTES).await {
        Ok(bytes) => Ok(bytes),
        Err(LimitedBodyError::TooLarge) => Err(json_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            "Request body is too large.",
        )),
        Err(LimitedBodyError::Empty) => Err(json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "bad_body",
            "Request body must contain one JSON object.",
        )),
        Err(LimitedBodyError::Invalid) => Err(json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "bad_body",
            "Malformed JSON body.",
        )),
    }
}

fn json_response(status: StatusCode, body: impl Into<Bytes>) -> Response<Body> {
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(body.into()))
        .unwrap();
    response.headers_mut().insert(
        "x-content-type-options",
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

fn json_error(status: StatusCode, code: &str, message: &str) -> Response<Body> {
    let body = serde_json::json!({ "error": code, "message": message });
    json_response(status, serde_json::to_vec(&body).unwrap())
}

impl Server {
    /// `GET /l2g/health` — pulso y capacidades. `TogetherServers.check`
    /// exige `protocol == 1` y `mode == "rooms"` para pintar la pastilla
    /// del servidor en verde; `officialOnly:false` deja pasar forks.
    pub fn mochy_health(&self) -> Response<Body> {
        let body = serde_json::json!({
            "name": "zynchro",
            "protocol": MOCHY_PROTOCOL_VERSION,
            "mode": "rooms",
            "needsPassword": false,
            "maxRoomSize": MOCHY_MAX_ROOM_SIZE,
            "officialOnly": false,
            "appVerified": true,
        });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// `POST /l2g/rooms` — crea una sala l2g y responde `{code, socket,
    /// hostKey}`. El cuerpo es `{size, roomBased, password?}`; el password
    /// se exige después en el `hello` del WS (como `LocalRoom`).
    pub async fn mochy_create_room(
        self: &Arc<Self>,
        request: &mut Request<hyper::body::Incoming>,
        source: String,
    ) -> Response<Body> {
        let bytes = match read_mochy_body(request).await {
            Ok(bytes) => bytes,
            Err(response) => return response,
        };
        let parsed: serde_json::Value = match serde_json::from_slice(&bytes) {
            Ok(parsed) => parsed,
            Err(_) => {
                return json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "bad_body",
                    "Malformed JSON body.",
                );
            }
        };
        let size = parsed["size"]
            .as_i64()
            .unwrap_or(4)
            .clamp(2, MOCHY_MAX_ROOM_SIZE);
        let room_based = parsed["roomBased"].as_bool().unwrap_or(false);
        let password = parsed["password"].as_str().unwrap_or_default().to_owned();
        let host_name = parsed["name"].as_str().unwrap_or("Host").to_owned();
        let client = match self.mochy_client_for_rest(&source) {
            Some(client) => client,
            None => {
                return json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_full",
                    "The l2g server is busy. Please try again in a few minutes.",
                );
            }
        };
        // La sala nace sobre el núcleo (protocolo Metrolist): código
        // canónico de 8; la cara pública Mochy es su prefijo de 6, igual
        // que con BitChord. El `hostKey` se genera aquí y se presenta en el
        // `hello` del anfitrión para reclamar su asiento.
        let create_request = wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: host_name,
            }
            .encode_to_vec(),
            0,
            false,
        );
        self.handle_message(&client, create_request, self.now_ms())
            .await;
        let Some(reply) = client.take_message() else {
            self.remove_client(&client).await;
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_full",
                "The l2g server is busy. Please try again in a few minutes.",
            );
        };
        let reply = match wire::decode_request(reply) {
            Ok(reply) => reply,
            Err(_) => {
                self.remove_client(&client).await;
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    "Unexpected room creation reply.",
                );
            }
        };
        if reply.msg_type != MSG_TYPE_ROOM_CREATED {
            let message = reply
                .decode_payload::<pb::ErrorPayload>()
                .map(|e| e.message)
                .unwrap_or_default();
            self.remove_client(&client).await;
            return json_error(StatusCode::SERVICE_UNAVAILABLE, "server_full", &message);
        }
        let created = reply.decode_payload::<pb::RoomCreatedPayload>().unwrap();
        let room = client.room().expect("client just created the room");
        // Fijar la extensión Mochy: tamaño, modo, password, hostKey y
        // asientos; el creador REST queda registrado como anfitrión l2g.
        let host_key = crate::server::generate_token();
        {
            let mut inner = room.inner.write();
            inner.mochy = Some(MochyRoomExt {
                size,
                room_based,
                password,
                host_key: host_key.clone(),
                seats: vec![None; size as usize],
                avatars: HashMap::new(),
                pending_ready: HashMap::new(),
                start_at: None,
            });
        }
        self.remove_client(&client).await;
        let alias = crate::codes::alias_of(&created.room_code).to_owned();
        // `socket` debe ser una URL ABSOLUTA: la app Mochy se la pasa tal
        // cual a `Request.Builder().url(...)` (OkHttp), y una ruta relativa
        // revienta ahí con excepción y cierre abrupto de la app.
        let socket = format!("{}/l2g/rooms/{alias}/ws", self.mochy_base_url(request));
        let body = serde_json::json!({
            "code": alias,
            "socket": socket,
            "hostKey": host_key,
        });
        json_response(StatusCode::CREATED, serde_json::to_vec(&body).unwrap())
    }

    /// `GET /l2g/rooms/{code}` — la info que la app lee antes de abrir el
    /// WS: `{size, roomBased, socket}` (y needsPassword, que el hello usa).
    pub fn mochy_room_info(
        &self,
        raw_code: &str,
        request: &Request<hyper::body::Incoming>,
    ) -> Response<Body> {
        let Some((code, room)) = self.resolve_mochy_room(raw_code) else {
            return json_error(
                StatusCode::NOT_FOUND,
                "no_such_room",
                "No room with that code.",
            );
        };
        let inner = room.inner.read();
        let ext = inner.mochy.as_ref();
        let size = ext.map_or(4, |e| e.size);
        let room_based = ext.is_some_and(|e| e.room_based);
        let needs_password = ext.is_some_and(|e| !e.password.is_empty());
        let alias = crate::codes::alias_of(&code).to_owned();
        drop(inner);
        // URL absoluta (ver mochy_create_room): la app la abre tal cual.
        let socket = format!("{}/l2g/rooms/{alias}/ws", self.mochy_base_url(request));
        let body = serde_json::json!({
            "size": size,
            "roomBased": room_based,
            "needsPassword": needs_password,
            "socket": socket,
        });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// Resuelve un código Mochy (alias de 6 o canónico de 8) a la sala viva
    /// del núcleo — mismo resolvedor compartido con BitChord.
    pub(crate) fn resolve_mochy_room(&self, raw_code: &str) -> Option<(String, Arc<Room>)> {
        let normalized = normalize_code(raw_code);
        if !is_valid_code(&normalized) {
            return None;
        }
        let registry = self.registry.read();
        match resolve_alias(&normalized, registry.rooms.keys().map(String::as_str)) {
            Some(code) => registry.rooms.get(&code).map(|room| (code, room.clone())),
            None => None,
        }
    }

    fn mochy_client_for_rest(&self, source: &str) -> Option<Arc<Client>> {
        if self.registry.read().clients.len() >= MAX_CLIENTS {
            return None;
        }
        let client = self.new_client(source.to_owned(), "mochy-rest");
        self.registry
            .write()
            .clients
            .insert(client.connection_id, client.clone());
        Some(client)
    }

    /// Base pública del servidor tal como la ve el cliente Mochy: el
    /// `Host` de la petición (con `x-forwarded-proto` detrás de un proxy
    /// de confianza) para construir URLs absolutas — la app Mochy pasa el
    /// campo `socket` tal cual a OkHttp y una ruta relativa la revienta.
    fn mochy_base_url(&self, request: &Request<hyper::body::Incoming>) -> String {
        let host = request
            .headers()
            .get(http::header::HOST)
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default();
        if host.is_empty() {
            return "http://localhost".to_owned();
        }
        let scheme = request
            .headers()
            .get("x-forwarded-proto")
            .and_then(|h| h.to_str().ok())
            .map(str::trim)
            .filter(|p| *p == "https" || *p == "http")
            .unwrap_or("http")
            .to_owned();
        format!("{scheme}://{host}")
    }

    /// Cliente puente para el WS l2g: nace con `pending` apuntando a la sala
    /// para que el `hello` encuentre la habitación sin token pre-upgrade
    /// (la autenticación real —hostKey/memberId/password— va dentro del
    /// primer frame, como en `LocalSocketServer` de Mochy).
    pub(crate) fn mochy_ws_client(&self, code: &str) -> Option<Arc<Client>> {
        if self.registry.read().clients.len() >= MAX_CLIENTS {
            return None;
        }
        let room = self.registry.read().rooms.get(code).cloned()?;
        let client = self.new_client(String::new(), "mochy-ws");
        client.identity.write().pending = Arc::downgrade(&room);
        self.registry
            .write()
            .clients
            .insert(client.connection_id, client.clone());
        Some(client)
    }
}

// ------------------------- WS l2g (upgrade + bucle) ----------------------

/// Bucle del WebSocket Mochy: tramas texto JSON sobre `/l2g/rooms/{code}/ws`.
/// Reutiliza el lector de frames del WS Metrolist (`websocket.rs`) con
/// payloads JSON — el mismo patrón del bucle BitChord (`run_bitchord_socket`)
/// pero con despacho `handle_mochy_frame`.
pub(crate) async fn run_mochy_socket(
    server: Arc<Server>,
    client: Arc<Client>,
    mut stream: tokio::net::TcpStream,
    initial: Bytes,
) {
    use crate::websocket::{parse_header, unmask};
    use bytes::Buf;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // Purga de mensajes encolados durante la fase REST (avisos del núcleo
    // previos a la apertura del socket, no frames entregables).
    while client.take_message().is_some() {}
    client.framed.store(true, Ordering::Relaxed);
    client.mark_mochy();
    let mut input = bytes::BytesMut::with_capacity(512);
    input.extend_from_slice(&initial);
    let mut fragments = Vec::new();
    let mut fragmented = false;
    let mut deadline = tokio::time::Instant::now()
        + Duration::from_millis(crate::bitchord_api::BC_IDLE_TIMEOUT_MS);
    let timer = tokio::time::sleep_until(crate::websocket::idle_timer_deadline(deadline));
    tokio::pin!(timer);
    loop {
        if client.aborted.load(Ordering::Acquire) {
            break;
        }
        // Despachar la cola de salida: tramas WS ya construidas (texto JSON).
        loop {
            let frame = {
                let mut queue = client.outbound.lock();
                queue.messages.pop_front()
            };
            let Some(frame) = frame else { break };
            if !matches!(frame.first(), Some(0x81)) {
                continue;
            }
            let _ = crate::websocket::write_bytes(&stream, &frame).await;
        }
        if client.is_closed() {
            let close = client.outbound.lock().close;
            if let Some((code, reason)) = close
                && code != 0
                && reason.len() <= 123
            {
                // Frame close WS completo (0x88 + longitud + código +
                // motivo): antes salía el payload sin cabecera y el
                // cliente lo veía como error de protocolo, no como cierre.
                let mut payload = [0; 127];
                payload[0] = 0x88;
                payload[1] = (reason.len() + 2) as u8;
                payload[2..4].copy_from_slice(&code.to_be_bytes());
                payload[4..reason.len() + 4].copy_from_slice(reason.as_bytes());
                let _ = crate::websocket::write_bytes(&stream, &payload[..reason.len() + 4]).await;
            }
            break;
        }
        let header = match parse_header(&input, fragmented, fragments.len()) {
            Ok(header) => header,
            Err(code) => {
                let _ = crate::websocket::write_bytes(&stream, &code.to_be_bytes()).await;
                break;
            }
        };
        if let Some(h) = header
            && input.len() >= h.size + h.len
        {
            let received_at = server.now_ms();
            // Desenmascarar en sitio sobre `input` (mismo patrón del bucle
            // BitChord): la máscara son los 4 bytes previos al payload.
            let mask = input[h.size - 4..h.size].try_into().unwrap();
            let payload = &mut input[h.size..h.size + h.len];
            unmask(payload, mask);
            match h.opcode {
                0..=2 => {
                    if fragmented || !h.fin {
                        fragments.extend_from_slice(payload);
                        fragmented = !h.fin;
                    }
                    if h.fin {
                        deadline = tokio::time::Instant::now()
                            + Duration::from_millis(crate::bitchord_api::BC_IDLE_TIMEOUT_MS);
                        let data: Bytes = if h.opcode == 0 {
                            fragments.as_slice().to_vec().into()
                        } else {
                            payload.to_vec().into()
                        };
                        fragments.clear();
                        handle_mochy_frame(&server, &client, data).await;
                    }
                }
                8 => {
                    // Close del protocolo WS: eco válido y fin.
                    let valid = if payload.is_empty() {
                        true
                    } else if payload.len() < 2 {
                        false
                    } else {
                        let code = u16::from_be_bytes(payload[..2].try_into().unwrap());
                        (matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999))
                            && std::str::from_utf8(&payload[2..]).is_ok()
                    };
                    let _ = crate::websocket::write_bytes(
                        &stream,
                        if valid { payload } else { &[3, 234] },
                    )
                    .await;
                    break;
                }
                9 => {
                    // Ping WS → Pong inmediato.
                    let mut pong = vec![0x8A, payload.len() as u8];
                    pong.extend_from_slice(payload);
                    let _ = crate::websocket::write_bytes(&stream, &pong).await;
                    deadline = tokio::time::Instant::now()
                        + Duration::from_millis(crate::bitchord_api::BC_IDLE_TIMEOUT_MS);
                }
                10 => {
                    deadline = tokio::time::Instant::now()
                        + Duration::from_millis(crate::bitchord_api::BC_IDLE_TIMEOUT_MS);
                }
                _ => unreachable!(),
            }
            let _ = received_at;
            input.advance(h.size + h.len);
            continue;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        if timer.deadline() <= now {
            timer
                .as_mut()
                .reset(crate::websocket::idle_timer_deadline(deadline));
        }
        if client.is_closed() {
            continue;
        }
        input.reserve(1);
        tokio::select! { biased;
            _ = client.abort.notified() => break,
            _ = client.notify.notified() => {},
            read = stream.read_buf(&mut input) => { match read { Ok(0) | Err(_) => break, Ok(_) => {} } },
            _ = &mut timer => {},
        }
    }
    client.hard_close();
    let _ = tokio::time::timeout(WRITE_TIMEOUT, stream.shutdown()).await;
    drop(stream);
    server.remove_client(&client).await;
}

/// Encola un frame JSON (trama texto) en la cola de salida del cliente.
pub(crate) fn mochy_enqueue_json(client: &Client, frame: &impl serde::Serialize) -> bool {
    let Ok(json) = serde_json::to_vec(frame) else {
        return false;
    };
    let mut out = bytes::BytesMut::with_capacity(json.len() + 10);
    out.extend_from_slice(&[0x81, 0]);
    match json.len() {
        0..=125 => out[1] = json.len() as u8,
        126..=65535 => {
            out[1] = 126;
            out.extend_from_slice(&(json.len() as u16).to_be_bytes());
        }
        _ => {
            out[1] = 127;
            out.extend_from_slice(&(json.len() as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(&json);
    // Trama ya construida (opcode texto): se encola sin re-framing. Antes
    // del handshake (`framed=false`) se descarta — como hace BitChord.
    if !client.framed.load(Ordering::Relaxed) {
        return true;
    }
    let frame = out.freeze();
    let mut queue = client.outbound.lock();
    if client.is_closed() || queue.messages.len() >= SEND_QUEUE_CAPACITY {
        return false;
    }
    queue.messages.push_back(frame);
    drop(queue);
    client.notify.notify_one();
    true
}

/// Procesa una trama JSON completa del WS Mochy.
pub(crate) async fn handle_mochy_frame(server: &Arc<Server>, client: &Arc<Client>, payload: Bytes) {
    if payload.len() > MOCHY_MAX_MESSAGE_BYTES {
        mochy_error(client, "too_large", None);
        return;
    }
    let message: serde_json::Value = match serde_json::from_slice(&payload) {
        Ok(message) => message,
        Err(_) => {
            mochy_error(client, "bad_message", None);
            return;
        }
    };
    let kind = message["t"].as_str().unwrap_or_default().to_owned();
    match kind.as_str() {
        "ping" => {
            let t0 = message["t0"].as_i64().unwrap_or(0);
            mochy_enqueue_json(
                client,
                &serde_json::json!({
                    "t": "pong",
                    "t0": t0,
                    "ts": server.now_ms(),
                }),
            );
        }
        "hello" => mochy_hello(server, client, &message).await,
        "seat" => mochy_seat(server, client, &message).await,
        "ready" => mochy_ready(server, client, &message).await,
        "suggest" => mochy_suggest(server, client, &message).await,
        "unsuggest" => mochy_unsuggest(server, client, &message).await,
        "leave" => mochy_leave(server, client).await,
        _ if is_host_control(&kind) => mochy_host_control(server, client, &message).await,
        _ => mochy_error(client, "unknown", Some(&kind)),
    }
}

fn is_host_control(kind: &str) -> bool {
    matches!(
        kind,
        "play" | "state" | "next" | "settings" | "transfer" | "kick" | "end"
    )
}

/// Aviso de sugerencia resuelta traducido al autor Mochy (ronda 19): el
/// aviso Protobuf del núcleo se perdía en su socket JSON. Aprobada →
/// frame `suggestion` con `status:"approved"` (la lista `suggestions`
/// refrescada y el `state` viajan aparte); rechazada → `error` nativo
/// `suggestion_rejected` sobre `suggest`, visible en su UI.
pub(crate) fn mochy_send_suggestion_notice(
    client: &Client,
    approved: bool,
    suggestion_id: &str,
    reason: &str,
) -> bool {
    if approved {
        mochy_enqueue_json(
            client,
            &serde_json::json!({
                "t": "suggestion",
                "status": "approved",
                "id": suggestion_id,
            }),
        )
    } else {
        let mut frame = serde_json::json!({
            "t": "error",
            "code": "suggestion_rejected",
            "about": "suggest",
            "id": suggestion_id,
        });
        if !reason.is_empty() {
            frame["message"] = serde_json::Value::String(reason.to_owned());
        }
        mochy_enqueue_json(client, &frame)
    }
}

/// Envía un frame `error` (código + about) a un cliente Mochy.
fn mochy_error(client: &Client, code: &str, about: Option<&str>) {
    let mut frame = serde_json::json!({ "t": "error", "code": code });
    if let Some(about) = about {
        frame["about"] = serde_json::Value::String(about.to_owned());
    }
    mochy_enqueue_json(client, &frame);
}

/// `hello` — registra al socket como anfitrión (hostKey), rejoin (memberId),
/// invitado nuevo o espectador (`spectate:true`).
async fn mochy_hello(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let version = message["v"].as_i64().unwrap_or(0);
    if version != MOCHY_PROTOCOL_VERSION {
        mochy_error(client, "old_protocol", Some("hello"));
        client.close(4003, "old_protocol");
        return;
    }
    let spectate = message["spectate"].as_bool().unwrap_or(false);
    let name = message["name"]
        .as_str()
        .unwrap_or("Guest")
        .trim()
        .to_owned();
    let name = if name.is_empty() {
        "Guest".to_owned()
    } else {
        name
    };
    let host_key = message["hostKey"].as_str().unwrap_or_default();
    let member_id = message["memberId"].as_str().unwrap_or_default();
    let password = message["password"].as_str().unwrap_or_default();
    // Metadatos de presentación (solo llegan en salas locales del propio
    // Mochy; en remotas el hello no los lleva — se guardan si aparecen).
    let hello_avatar = message["avatar"].as_str().unwrap_or_default().to_owned();
    let hello_handle = message["handle"].as_str().unwrap_or_default().to_owned();
    let Some(room) = client.pending_room().or_else(|| client.room()) else {
        mochy_error(client, "no_such_room", Some("hello"));
        client.close(4003, "no_such_room");
        return;
    };
    /// Guarda avatar/handle del hello bajo el id de miembro ya resuelto.
    struct HelloMeta<'a> {
        avatar: &'a str,
        handle: &'a str,
    }
    fn store_hello_meta(room: &Arc<Room>, meta: &HelloMeta<'_>, member_id: &str) {
        if meta.avatar.is_empty() && meta.handle.is_empty() {
            return;
        }
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy {
            ext.avatars.insert(
                member_id.to_owned(),
                (meta.avatar.to_owned(), meta.handle.to_owned()),
            );
        }
    }
    let hello_meta = HelloMeta {
        avatar: &hello_avatar,
        handle: &hello_handle,
    };
    // Password de sala (la extensión lo define; LocalRoom lo exige aquí).
    {
        let inner = room.inner.read();
        if let Some(ext) = &inner.mochy
            && !ext.password.is_empty()
            && ext.password != password
        {
            mochy_error(client, "bad_password", Some("hello"));
            client.close(4003, "bad_password");
            return;
        }
    }
    if spectate {
        send_mochy_welcome(server, client, &room, MochyWelcome::Spectator);
        return;
    }
    // Rejoin: memberId con asiento revivible dentro de la gracia.
    if host_key.is_empty()
        && !member_id.is_empty()
        && rejoin_mochy_member(server, client, &room, member_id, &name).await
    {
        store_hello_meta(&room, &hello_meta, member_id);
        send_mochy_welcome(server, client, &room, MochyWelcome::Rejoined);
        broadcast_mochy_members(server, &room);
        return;
    }
    // Anfitrión con hostKey válido: reclama el asiento de host del núcleo.
    if !host_key.is_empty() {
        let host_ok = {
            let inner = room.inner.read();
            inner.mochy.as_ref().is_some_and(|e| e.host_key == host_key)
        };
        if host_ok {
            claim_mochy_host(server, client, &room, &name).await;
            store_hello_meta(&room, &hello_meta, &client.identity.read().id);
            send_mochy_welcome(server, client, &room, MochyWelcome::Host);
            broadcast_mochy_members(server, &room);
            return;
        }
    }
    // Invitado: unión por el núcleo. l2g no tiene banner de aprobación
    // (como BitChord), pero con anfitrión Metrolist la decisión es suya.
    // El WS nace con `pending` apuntando a la sala para hallarla sin token;
    // el join_room del núcleo rechaza un cliente con pending vivo, así que
    // se libera aquí (la sala ya está resuelta arriba como `room`).
    client.identity.write().pending = std::sync::Weak::new();
    let join_request = wire::encode_envelope(
        MSG_TYPE_JOIN_ROOM,
        pb::JoinRoomPayload {
            room_code: room.code.clone(),
            username: name.clone(),
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, join_request, server.now_ms())
        .await;
    // ¿Anfitrión Metrolist (con banner propio) o l2g/BitChord (auto)? Se
    // decide por el tipo de host, no por el estado del join: un host Mochy
    // nunca responde un APPROVE_JOIN manual.
    let host_is_metro = {
        let inner = room.inner.read();
        inner
            .host
            .as_ref()
            .is_some_and(|h| !h.is_bitchord() && !h.is_mochy())
    };
    if client.pending_room().is_some() && host_is_metro {
        // Anfitrión Metrolist: el join queda pendiente para su banner; el
        // welcome llega al aprobar (long-poll como el join REST BitChord).
        let deadline = tokio::time::Instant::now() + crate::bitchord_api::BC_JOIN_DECISION_WAIT;
        while tokio::time::Instant::now() < deadline {
            if client.room().is_some() {
                break;
            }
            if let Some(msg) = client
                .take_message()
                .and_then(|m| wire::decode_request(m).ok())
                && msg.msg_type == MSG_TYPE_JOIN_REJECTED
            {
                mochy_error(client, "join_rejected", Some("hello"));
                client.close(4003, "join_rejected");
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    } else {
        // Anfitrión l2g/BitChord: aprobación automática del lado servidor,
        // también si el join_room quedó pendiente esperando ese APPROVE.
        if client.pending_room().is_some() || client.room().is_none() {
            approve_mochy_join(server, client, &room).await;
        }
    }
    if client.room().is_none() {
        // Llena o rechazada: el error ya está encolado por el núcleo.
        let code = take_mochy_error_code(client).unwrap_or_else(|| "room_full".to_owned());
        mochy_error(client, code.as_str(), Some("hello"));
        let static_reason: &'static str = match code.as_str() {
            "room_full" => "room_full",
            "not_host" => "not_host",
            "bad_password" => "bad_password",
            "join_rejected" => "join_rejected",
            _ => "refused",
        };
        client.close(4003, static_reason);
        return;
    }
    send_mochy_welcome(server, client, &room, MochyWelcome::Joined);
    store_hello_meta(&room, &hello_meta, &client.identity.read().id);
    broadcast_mochy_members(server, &room);
}

/// Lee el código del último error encolado del núcleo (si hay).
fn take_mochy_error_code(client: &Client) -> Option<String> {
    while let Some(msg) = client.take_message() {
        if let Ok(decoded) = wire::decode_request(msg)
            && decoded.msg_type == MSG_TYPE_ERROR
            && let Ok(payload) = decoded.decode_payload::<pb::ErrorPayload>()
        {
            return Some(payload.code);
        }
    }
    None
}

enum MochyWelcome {
    Host,
    Joined,
    Rejoined,
    Spectator,
}

/// Aprobación automática desde el lado host (misma vía que el adaptador
/// BitChord: handle_message con APPROVE_JOIN desde el cliente host).
async fn approve_mochy_join(server: &Arc<Server>, client: &Arc<Client>, room: &Arc<Room>) {
    let host_client = {
        let inner = room.inner.read();
        inner.host.clone()
    };
    let Some(host) = host_client else { return };
    let request = wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload {
            user_id: client.id(),
        }
        .encode_to_vec(),
        0,
        false,
    );
    server.handle_message(&host, request, server.now_ms()).await;
}

/// Rejoin de un miembro caído dentro de la gracia: revive su sesión del
/// núcleo (mismo asiento; sin duplicados).
async fn rejoin_mochy_member(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    member_id: &str,
    name: &str,
) -> bool {
    // Reingreso cómodo pero acotado (ronda 17): memberId es público
    // (viaja en members/welcome), así que solo revive invitados
    // DESCONECTADOS — nunca al anfitrión (eso exige hostKey) ni a una
    // sesión viva (antes un tercer socket suplantaba a cualquiera,
    // incluido el host, desplazándolo).
    {
        let inner = room.inner.read();
        let revivable = inner.disconnected.get(member_id).is_some_and(|session| {
            !session.is_host && inner.state.host_id != member_id && inner.owner_id != member_id
        }) && !inner.clients.contains_key(member_id);
        if !revivable {
            return false;
        }
    }
    // Sin sync_gate aquí: el RECONNECT del núcleo toma el suyo propio y
    // un lock externo previo lo interbloquearía (lección del adaptador
    // BitChord con APPROVE_JOIN).
    let token = {
        let registry = server.registry.read();
        registry
            .user_tokens
            .get(&(room.code.clone(), member_id.to_owned()))
            .and_then(|tokens| tokens.iter().next().cloned())
    };
    let Some(token) = token else {
        return false;
    };
    client.identity.write().id = member_id.to_owned();
    // Liberar el pending del WS antes del RECONNECT (el núcleo lo rechaza
    // si hay una solicitud pendiente viva).
    client.identity.write().pending = std::sync::Weak::new();
    let request = wire::encode_envelope(
        MSG_TYPE_RECONNECT,
        pb::ReconnectPayload {
            session_token: token,
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    if client.room().is_some() {
        client.identity.write().username = name.to_owned();
        true
    } else {
        false
    }
}

/// El anfitrión con hostKey toma el asiento de host del núcleo (rejoin del
/// anfitrión o primer claim tras crear por REST).
async fn claim_mochy_host(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    name: &str,
) {
    // Sin sync_gate (el núcleo toma el suyo en el RECONNECT).
    client.identity.write().username = name.to_owned();
    // Rejoin de la sesión del anfitrión si existe (host caído que vuelve).
    let host_id = {
        let inner = room.inner.read();
        inner.state.host_id.clone()
    };
    if !host_id.is_empty() {
        let token = {
            let registry = server.registry.read();
            registry
                .user_tokens
                .get(&(room.code.clone(), host_id.clone()))
                .and_then(|tokens| tokens.iter().next().cloned())
        };
        if let Some(token) = token
            && !host_id.is_empty()
        {
            client.identity.write().id = host_id.clone();
            // El WS nace con `pending` apuntando a la sala (para que el
            // hello encuentre la habitación sin token): el RECONNECT del
            // núcleo lo rechaza si sigue pendiente, así que se libera aquí.
            client.identity.write().pending = std::sync::Weak::new();
            let request = wire::encode_envelope(
                MSG_TYPE_RECONNECT,
                pb::ReconnectPayload {
                    session_token: token,
                }
                .encode_to_vec(),
                0,
                false,
            );
            server
                .handle_message(client, request, server.now_ms())
                .await;
        }
    }
    // El RECONNECT restaura el username de la sesión grabada al crear la
    // sala (el POST l2g no lleva `name`, así que nació como "Host"): se
    // reescribe aquí con el nombre real del `hello` para que el `welcome`
    // y los frames `members` lo enseñen, igual que hace el flujo join.
    {
        let mut inner = room.inner.write();
        let client_id = client.identity.read().id.clone();
        for user in &mut inner.state.users {
            if user.user_id == client_id {
                user.username = name.to_owned();
            }
        }
    }
}

/// Envía el frame `welcome` con la instantánea de la sala.
fn send_mochy_welcome(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    kind: MochyWelcome,
) {
    let now = server.now_ms();
    let snapshot = {
        let inner = room.inner.read();
        let ext = inner.mochy.as_ref();
        let size = ext.map_or(4, |e| e.size);
        let room_based = ext.is_some_and(|e| e.room_based);
        let members: Vec<serde_json::Value> = inner
            .state
            .users
            .iter()
            .map(|u| {
                let mut m = serde_json::json!({
                    "id": u.user_id,
                    "name": u.username,
                    "host": u.is_host,
                    "away": !u.is_connected,
                });
                if let Some(ext) = ext {
                    // Asiento l2g del miembro (si lo tiene).
                    let seat = ext
                        .seats
                        .iter()
                        .position(|s| s.as_deref() == Some(u.user_id.as_str()));
                    if let Some(seat) = seat {
                        m["seat"] = serde_json::Value::from(seat as i64);
                    }
                    // Avatar/handle del hello (solo salas locales Mochy).
                    if let Some((avatar, handle)) = ext.avatars.get(&u.user_id) {
                        if !avatar.is_empty() {
                            m["avatar"] = serde_json::Value::String(avatar.clone());
                        }
                        if !handle.is_empty() {
                            m["handle"] = serde_json::Value::String(handle.clone());
                        }
                    }
                }
                m
            })
            .collect();
        let seats: Vec<serde_json::Value> = ext
            .map(|e| {
                e.seats
                    .iter()
                    .map(|s| match s {
                        Some(id) => serde_json::Value::String(id.clone()),
                        None => serde_json::Value::Null,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let start_at = ext.and_then(|e| e.start_at);
        let state = mochy_state_with_start(&inner.state, start_at);
        let suggestions: Vec<serde_json::Value> = inner
            .suggestions
            .values()
            .map(|s| {
                serde_json::json!({
                    "id": s.id,
                    "by": s.from_user_id,
                    "byName": s.from_username,
                    "track": mochy_track_object(s.track.as_deref()),
                })
            })
            .collect();
        let alias = crate::codes::alias_of(&room.code).to_owned();
        (
            alias,
            size,
            room_based,
            members,
            seats,
            state,
            suggestions,
            inner.host_only_control(),
        )
    };
    let (alias, size, room_based, members, seats, state, suggestions, host_only) = snapshot;
    let you = match kind {
        MochyWelcome::Spectator => serde_json::json!({
            "memberId": serde_json::Value::Null,
            "host": false,
            "spectator": true,
        }),
        MochyWelcome::Host | MochyWelcome::Rejoined => {
            let host = client.room().is_some_and(|_| {
                let inner = room.inner.read();
                inner.host.as_ref().is_some_and(|h| Arc::ptr_eq(h, client))
            });
            serde_json::json!({ "memberId": client.id(), "host": host })
        }
        MochyWelcome::Joined => {
            let host = {
                let inner = room.inner.read();
                inner.host.as_ref().is_some_and(|h| Arc::ptr_eq(h, client))
            };
            serde_json::json!({ "memberId": client.id(), "host": host })
        }
    };
    let frame = serde_json::json!({
        "t": "welcome",
        "v": MOCHY_PROTOCOL_VERSION,
        "you": you,
        "serverNow": now,
        "room": {
            "code": alias,
            "size": size,
            "roomBased": room_based,
            "official": false,
            "members": members,
            "seats": seats,
            "state": state,
            "suggestions": suggestions,
            "hostOnlyControl": host_only,
        },
    });
    mochy_enqueue_json(client, &frame);
}

/// `state` l2g con el instante de arranque de la barrera: cuando la
/// extensión fijó un `start_at` y la pista está sonando, el `at` sale de
/// ahí para que la app calcule la posición con su reloj del servidor.
fn mochy_state_with_start(state: &RoomState, start_at: Option<i64>) -> serde_json::Value {
    let track = state.current_track().map(|t| mochy_track_object(Some(t)));
    let at = if state.is_playing {
        start_at.or(Some(state.last_update))
    } else {
        Some(state.last_update)
    }
    .unwrap_or(state.last_update);
    serde_json::json!({
        "rev": state.revision as i64,
        "track": track,
        "positionMs": state.position,
        "at": at,
        "playing": state.is_playing,
        "speed": 1.0f64,
        "waiting": false,
    })
}

/// Un `TrackRecord` del núcleo → objeto `SharedTrack` de Mochy.
fn mochy_track_object(track: Option<&TrackRecord>) -> serde_json::Value {
    match track {
        Some(t) => {
            let info = t.info();
            let mut obj = serde_json::json!({
                "yt": info.id,
                "title": info.title,
                "artists": info
                    .artist
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>(),
                "durationMs": info.duration,
            });
            // Carátula y álbum: el `thumb` del SharedTrack de Mochy es la
            // URL que su UI carga como imagen de la pista en reproducción.
            if !info.thumbnail.is_empty() {
                obj["thumb"] = serde_json::Value::String(info.thumbnail.clone());
            }
            if !info.album.is_empty() {
                obj["album"] = serde_json::Value::String(info.album.clone());
            }
            obj
        }
        None => serde_json::Value::Null,
    }
}

/// `ready` — el invitado cargó la pista del `load`; baja su entrada de la
/// barrera de arranque (el `start` común sale cuando todos respondieron o
/// al vencer el techo de `MOCHY_BARRIER_MS`).
async fn mochy_ready(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let rev = message["rev"].as_i64().unwrap_or_default();
    let Some(room) = client.room() else {
        return;
    };
    let id = client.identity.read().id.clone();
    let mut inner = room.inner.write();
    let _ = server;
    let _ = rev;
    if let Some(ext) = &mut inner.mochy {
        ext.pending_ready.remove(&id);
    }
}

/// `seat` — ocupa o libera un asiento de la sala roomBased.
async fn mochy_seat(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("seat"));
        return;
    };
    let index = match message["index"].as_i64() {
        Some(index) => index,
        None => {
            // null → soltar el asiento (fixture 01).
            let mut inner = room.inner.write();
            if let Some(ext) = &mut inner.mochy {
                for seat in ext.seats.iter_mut() {
                    if seat.as_deref() == Some(client.id().as_str()) {
                        *seat = None;
                    }
                }
            }
            drop(inner);
            broadcast_mochy_members(server, &room);
            return;
        }
    };
    let mut inner = room.inner.write();
    let Some(ext) = &mut inner.mochy else {
        mochy_error(client, "not_room_based", Some("seat"));
        return;
    };
    if !ext.room_based {
        mochy_error(client, "not_room_based", Some("seat"));
        return;
    }
    if index < 0 || index >= ext.size {
        mochy_error(client, "bad_seat", Some("seat"));
        return;
    }
    if ext.seats[index as usize].is_some() {
        let frame = serde_json::json!({
            "t": "error",
            "code": "seat_taken",
            "about": "seat",
            "index": index,
        });
        mochy_enqueue_json(client, &frame);
        return;
    }
    ext.seats[index as usize] = Some(client.id());
    drop(inner);
    broadcast_mochy_members(server, &room);
}

/// `suggest` — sugerencia de pista (nativa en el núcleo).
async fn mochy_suggest(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("suggest"));
        return;
    };
    let track = &message["track"];
    let title = track["title"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .to_owned();
    if title.is_empty() {
        mochy_error(client, "bad_track", Some("suggest"));
        return;
    }
    let artists = track["artists"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();
    let request = wire::encode_envelope(
        MSG_TYPE_SUGGEST_TRACK,
        pb::SuggestTrackPayload {
            track_info: Some(pb::TrackInfo {
                id: track["yt"].as_str().unwrap_or_default().to_owned(),
                title,
                artist: artists,
                album: track["album"].as_str().unwrap_or_default().to_owned(),
                thumbnail: track["thumb"].as_str().unwrap_or_default().to_owned(),
                duration: track["durationMs"].as_i64().unwrap_or(0),
                ..Default::default()
            }),
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    // La lista actualizada llega a todos como frame `suggestions`.
    broadcast_mochy_suggestions(server, &room);
}

/// `unsuggest` — solo anfitrión (retira una sugerencia).
async fn mochy_unsuggest(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("unsuggest"));
        return;
    };
    let is_host = {
        let inner = room.inner.read();
        inner.is_host(client)
    };
    if !is_host {
        mochy_error(client, "not_host", Some("unsuggest"));
        return;
    }
    let id = message["id"].as_str().unwrap_or_default();
    let request = wire::encode_envelope(
        MSG_TYPE_REJECT_SUGGESTION,
        pb::RejectSuggestionPayload {
            suggestion_id: id.to_owned(),
            ..Default::default()
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    broadcast_mochy_suggestions(server, &room);
}

/// `leave` — salida limpia del miembro.
async fn mochy_leave(server: &Arc<Server>, client: &Arc<Client>) {
    let Some(room) = client.room() else { return };
    // Higiene de la barrera: un invitado pendiente de `ready` que se va
    // no debe bloquear el arranque del resto hasta agotar el techo.
    let id = client.identity.read().id.clone();
    {
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy {
            ext.pending_ready.remove(&id);
            ext.avatars.remove(&id);
        }
    }
    let request = wire::encode_envelope(
        MSG_TYPE_LEAVE_ROOM,
        pb::LeaveRoomPayload {}.encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
}

/// Controles l2g → mensajes nativos del núcleo, con la matriz de
/// democracia de la ronda 19:
/// - Moderación (`transfer`/`kick`/`end`/`settings` y el anuncio
///   `next` de precarga, que no es un skip) siempre solo-anfitrión.
/// - `play`/`state`: el anfitrión siempre; el invitado directo en
///   democracia; en host-only el `play` se sugiere (banner/lista/rechazo
///   según la cara del anfitrión) y el `state` rebota `not_host`.
/// - La barrera `load→ready→start` es solo de la cara Mochy con
///   anfitrión Mochy: con anfitrión Metrolist/BitChord no hay barrera.
async fn mochy_host_control(
    server: &Arc<Server>,
    client: &Arc<Client>,
    message: &serde_json::Value,
) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("host"));
        return;
    };
    let (is_host, host_only, face) = {
        let inner = room.inner.read();
        (
            inner.is_host(client),
            inner.host_only_control(),
            inner.host_face(),
        )
    };
    let kind = message["t"].as_str().unwrap_or_default();
    if !is_host {
        match kind {
            "play" if host_only => {
                // Host-only: la pista pedida se sugiere por la vía nativa.
                mochy_suggest(server, client, message).await;
                return;
            }
            "play" | "state" if !host_only => {}
            _ => {
                mochy_error(client, "not_host", Some(kind));
                return;
            }
        }
    }
    let native = match kind {
        "play" => {
            let track = &message["track"];
            let title = track["title"].as_str().unwrap_or_default().to_owned();
            if title.is_empty() {
                mochy_error(client, "bad_track", Some("play"));
                return;
            }
            let position = message["positionMs"].as_i64().unwrap_or(0);
            wire::encode_envelope(
                MSG_TYPE_PLAYBACK_ACTION,
                pb::PlaybackActionPayload {
                    action: ACTION_CHANGE_TRACK.into(),
                    track_info: Some(pb::TrackInfo {
                        id: track["yt"].as_str().unwrap_or_default().to_owned(),
                        title,
                        artist: track["artists"]
                            .as_array()
                            .map(|a| {
                                a.iter()
                                    .filter_map(|v| v.as_str())
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            })
                            .unwrap_or_default(),
                        album: track["album"].as_str().unwrap_or_default().to_owned(),
                        // Carátula: el `thumb` del SharedTrack viaja en el
                        // TrackInfo del núcleo para que los `welcome` de
                        // invitados posteriores también la dibujen.
                        thumbnail: track["thumb"].as_str().unwrap_or_default().to_owned(),
                        duration: track["durationMs"].as_i64().unwrap_or(0),
                        ..Default::default()
                    }),
                    position,
                    host_sequence: 0,
                    ..Default::default()
                }
                .encode_to_vec(),
                0,
                false,
            )
        }
        "state" => {
            let playing = message["playing"].as_bool().unwrap_or(false);
            let position = message["positionMs"].as_i64().unwrap_or(0);
            let action = if playing { ACTION_PLAY } else { ACTION_PAUSE };
            wire::encode_envelope(
                MSG_TYPE_PLAYBACK_ACTION,
                pb::PlaybackActionPayload {
                    action: action.into(),
                    position,
                    host_sequence: 0,
                    ..Default::default()
                }
                .encode_to_vec(),
                0,
                false,
            )
        }
        "kick" => {
            let member_id = message["memberId"].as_str().unwrap_or_default();
            wire::encode_envelope(
                MSG_TYPE_KICK_USER,
                pb::KickUserPayload {
                    user_id: member_id.to_owned(),
                    ..Default::default()
                }
                .encode_to_vec(),
                0,
                false,
            )
        }
        "transfer" => {
            let member_id = message["memberId"].as_str().unwrap_or_default();
            wire::encode_envelope(
                MSG_TYPE_TRANSFER_HOST,
                pb::TransferHostPayload {
                    new_host_id: member_id.to_owned(),
                }
                .encode_to_vec(),
                0,
                false,
            )
        }
        "end" => {
            // Fin de sala para todos (bye "ended").
            let _ = message;
            let request = wire::encode_envelope(
                MSG_TYPE_LEAVE_ROOM,
                pb::LeaveRoomPayload {}.encode_to_vec(),
                0,
                false,
            );
            server
                .handle_message(client, request, server.now_ms())
                .await;
            let sockets: Vec<Arc<Client>> = {
                let inner = room.inner.read();
                inner
                    .clients()
                    .into_iter()
                    .filter(|c| c.is_mochy())
                    .collect()
            };
            for socket in sockets {
                mochy_enqueue_json(
                    &socket,
                    &serde_json::json!({ "t": "bye", "reason": "ended" }),
                );
                socket.close(1000, "ended");
            }
            return;
        }
        "next" => {
            // `next` solo precalienta la siguiente pista (sendNextUp del
            // anfitrión): se retransmite a los invitados para que su
            // preloader la cargue y el salto no espere a la red.
            let next_frame = serde_json::json!({
                "t": "next",
                "track": message["track"],
            });
            let sockets: Vec<Arc<Client>> = {
                let inner = room.inner.read();
                inner
                    .clients()
                    .into_iter()
                    .filter(|c| c.is_mochy() && !Arc::ptr_eq(c, client))
                    .collect()
            };
            for socket in sockets {
                mochy_enqueue_json(&socket, &next_frame);
            }
            return;
        }
        "settings" => {
            // Ajustes de sala. La app Mochy no tiene toggle nativo de
            // «solo yo controlo» conocido; como extensión Zynchro el
            // anfitrión puede fijar el flag generalizado con
            // `hostOnlyControl` (o `hostOnly`) en este frame y se respeta
            // cross-protocolo (ronda 19). El resto se asiente sin error.
            if let Some(enabled) = message["hostOnlyControl"]
                .as_bool()
                .or_else(|| message["hostOnly"].as_bool())
            {
                room.inner.write().bc.host_only_control = enabled;
                broadcast_mochy_members(server, &room);
            }
            return;
        }
        _ => {
            mochy_error(client, "unknown", Some(kind));
            return;
        }
    };
    let was_change_track = kind == "play";
    let was_resume = kind == "state" && message["playing"].as_bool().unwrap_or(false);
    let was_pause = kind == "state" && !message["playing"].as_bool().unwrap_or(false);
    server.handle_message(client, native, server.now_ms()).await;
    // El estado resultante se refleja en el broadcast del núcleo; los
    // sockets Mochy reciben el frame `state` l2g con el rev nuevo.
    broadcast_mochy_state(server, &room);
    // Los sockets BitChord de la sala tampoco reciben el broadcast Protobuf
    // del núcleo: se les emite un frame `state`+`queue` fresco en el acto
    // (antes solo llegaba el heartbeat de 5 s: un invitado BitChord seguía
    // oyendo la pista vieja hasta 5 s tras cada cambio, y con `setTrack`
    // rebotaba el playhead — ronda 12).
    crate::bitchord_api::notify_bc_state_and_queue(&room, server.now_ms()).await;
    // Barrera l2g de arranque: la app espera `load` (invitados cargan y
    // responden `ready`) y después `start` con el instante común — sin
    // `start` nadie hace autoplay, solo el host tocando solo.
    if face == HostFace::Mochy && was_pause {
        // Pausa con anfitrión Mochy: la barrera en curso (si la había)
        // muere — un `start` posterior dejaría sonando a quien ya cargó.
        mochy_cancel_barrier(&room);
    }
    if face == HostFace::Mochy && (was_change_track || was_resume) {
        mochy_start_barrier(server, &room, was_change_track, client).await;
    }
}

/// Anula una barrera en curso (pausa del anfitrión, pista nueva).
fn mochy_cancel_barrier(room: &Arc<Room>) {
    let mut inner = room.inner.write();
    if let Some(ext) = &mut inner.mochy {
        ext.pending_ready.clear();
        ext.start_at = None;
    }
}

/// Ejecuta la barrera de arranque l2g: `load` a los invitados → `ready` de
/// todos (techo `MOCHY_BARRIER_MS`) → `start` común con `atServerMs` para
/// el autoplay sincronizado de la sala. Con `fresh_load = false` (reanudar
/// tras pausa, pista ya cargada en todos) el `load` se omite y el `start`
/// sale enseguida: es el `resume` de LocalRoom.
async fn mochy_start_barrier(
    server: &Arc<Server>,
    room: &Arc<Room>,
    fresh_load: bool,
    trigger: &Arc<Client>,
) {
    let (track, position, revision) = {
        let inner = room.inner.read();
        let Some(track) = inner.state.current_track() else {
            return;
        };
        (
            mochy_track_object(Some(track)),
            inner.state.position,
            inner.state.revision,
        )
    };
    if track.is_null() {
        return;
    }
    // Invitados Mochy de la sala (conectados y con asiento), salvo quien
    // disparó el play: ya tiene la pista cargada y su runner está dentro
    // de esta barrera — esperar su `ready` sería esperar a sí mismo
    // hasta el techo de 6 s (invitado en democracia, ronda 19).
    let guests: Vec<Arc<Client>> = {
        let inner = room.inner.read();
        inner
            .clients()
            .into_iter()
            .filter(|c| c.is_mochy() && !inner.is_host(c) && !Arc::ptr_eq(c, trigger))
            .filter(|c| {
                inner
                    .state
                    .users
                    .iter()
                    .any(|u| u.user_id == c.identity.read().id && u.is_connected)
            })
            .collect()
    };
    if !guests.is_empty() && fresh_load {
        let load = serde_json::json!({
            "t": "load",
            "rev": revision,
            "track": track,
            "positionMs": position,
        });
        // Se marcan los pendientes de la barrera y se envía el `load`.
        {
            let mut inner = room.inner.write();
            if let Some(ext) = &mut inner.mochy {
                ext.pending_ready.clear();
                ext.start_at = None;
                for guest in &guests {
                    ext.pending_ready
                        .insert(guest.identity.read().id.clone(), server.now_ms());
                }
            }
        }
        for guest in &guests {
            mochy_enqueue_json(guest, &load);
        }
        // Espera de los `ready` (techo de la barrera; sondeo fino para que
        // el arranque salga en cuanto responde el último, no al tick).
        let deadline = tokio::time::Instant::now() + Duration::from_millis(MOCHY_BARRIER_MS);
        while tokio::time::Instant::now() < deadline {
            let remaining = {
                let inner = room.inner.read();
                inner.mochy.as_ref().map_or(0, |e| e.pending_ready.len())
            };
            if remaining == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    // `start` común a toda la sala (anfitrión incluido): el instante de
    // arranque sale del reloj del servidor y del anticipo de `LocalRoom`.
    // Sin invitados (o reanudando sin `load`) no hay a quién esperar: el
    // anticipo es 0 para que el anfitrión solo no note retraso alguno.
    // Antes de emitirlo, el núcleo pasa a «playing» en el instante del
    // arranque — así el `state` l2g que sigue al start (y cualquier
    // welcome posterior) es coherente: playing:true con `at` = arranque.
    let solo = guests.is_empty() || !fresh_load;
    let at_server_ms = server.now_ms() + if solo { 0 } else { MOCHY_START_LEAD_MS };
    let position = {
        let inner = room.inner.read();
        inner.state.position
    };
    {
        let mut inner = room.inner.write();
        if inner.state.current_track().is_some() {
            inner.state.is_playing = true;
            inner.state.last_update = at_server_ms;
            inner.state.revision += 1;
        }
        if let Some(ext) = &mut inner.mochy {
            ext.start_at = Some(at_server_ms);
        }
    }
    let revision = {
        let inner = room.inner.read();
        inner.state.revision as i64
    };
    let sockets: Vec<Arc<Client>> = {
        let inner = room.inner.read();
        inner
            .clients()
            .into_iter()
            .filter(|c| c.is_mochy())
            .collect()
    };
    let start = serde_json::json!({
        "t": "start",
        "rev": revision,
        "atServerMs": at_server_ms,
        "positionMs": position,
    });
    for socket in sockets {
        mochy_enqueue_json(&socket, &start);
    }
    // Refrescar el `state` l2g tras el arranque.
    broadcast_mochy_state(server, room);
}

/// Difunde el frame `members` a los sockets Mochy de la sala.
pub(crate) fn broadcast_mochy_members(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_members_at(room, server.now_ms());
}

/// Igual que [broadcast_mochy_members] sin `Arc<Server>` a mano (rutas del
/// núcleo como el broadcast de membresía). El `server_ms` del frame usa el
/// reloj de pared — solo etiqueta el frame, no alimenta cálculo de posición.
pub(crate) fn broadcast_mochy_members_from_server_time(room: &Arc<Room>) {
    broadcast_mochy_members_at(room, crate::server::wall_ms());
}

fn broadcast_mochy_members_at(room: &Arc<Room>, server_ms: i64) {
    let sockets: Vec<Arc<Client>> = {
        let inner = room.inner.read();
        inner
            .clients()
            .into_iter()
            .filter(|c| c.is_mochy())
            .collect()
    };
    if sockets.is_empty() {
        return;
    }
    let inner = room.inner.read();
    let members: Vec<serde_json::Value> = inner
        .state
        .users
        .iter()
        .map(|u| {
            let mut m = serde_json::json!({
                "id": u.user_id,
                "name": u.username,
                "host": u.is_host,
                "away": !u.is_connected,
            });
            if let Some(ext) = &inner.mochy {
                let seat = ext
                    .seats
                    .iter()
                    .position(|s| s.as_deref() == Some(u.user_id.as_str()));
                if let Some(seat) = seat {
                    m["seat"] = serde_json::Value::from(seat as i64);
                }
            }
            m
        })
        .collect();
    let seats: Vec<serde_json::Value> = inner
        .mochy
        .as_ref()
        .map(|e| {
            e.seats
                .iter()
                .map(|s| match s {
                    Some(id) => serde_json::Value::String(id.clone()),
                    None => serde_json::Value::Null,
                })
                .collect()
        })
        .unwrap_or_default();
    drop(inner);
    let host_only = room.inner.read().host_only_control();
    let frame = serde_json::json!({
        "t": "members",
        "members": members,
        "seats": seats,
        "hostOnlyControl": host_only,
        "server_ms": server_ms,
    });
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

/// Difunde el frame `suggestions` (lista completa) a los sockets Mochy.
pub(crate) fn broadcast_mochy_suggestions(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_suggestions_from(server.as_ref(), room);
}

/// Variante por referencia plana para llamadores con `&Server` (rutas del
/// núcleo como la aprobación idempotente de sugerencias).
pub(crate) fn broadcast_mochy_suggestions_from(server: &Server, room: &Arc<Room>) {
    let sockets: Vec<Arc<Client>> = {
        let inner = room.inner.read();
        inner
            .clients()
            .into_iter()
            .filter(|c| c.is_mochy())
            .collect()
    };
    if sockets.is_empty() {
        return;
    }
    let inner = room.inner.read();
    let items: Vec<serde_json::Value> = inner
        .suggestions
        .values()
        .map(|s| {
            serde_json::json!({
                "id": s.id,
                "by": s.from_user_id,
                "byName": s.from_username,
                "track": mochy_track_object(s.track.as_deref()),
            })
        })
        .collect();
    drop(inner);
    let frame = serde_json::json!({
        "t": "suggestions",
        "items": items,
        "server_ms": server.now_ms(),
    });
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

/// Difunde el frame `state` l2g (rev/position/playing) a los sockets Mochy.
pub(crate) fn broadcast_mochy_state(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_state_from(server.as_ref(), room);
}

/// Variante por referencia plana para llamadores con `&Server` (rutas del
/// núcleo como el notify de playback a invitados Mochy).
pub(crate) fn broadcast_mochy_state_from(server: &Server, room: &Arc<Room>) {
    let sockets: Vec<Arc<Client>> = {
        let inner = room.inner.read();
        inner
            .clients()
            .into_iter()
            .filter(|c| c.is_mochy())
            .collect()
    };
    if sockets.is_empty() {
        return;
    }
    let state = {
        let inner = room.inner.read();
        let start_at = inner.mochy.as_ref().and_then(|e| e.start_at);
        mochy_state_with_start(&inner.state, start_at)
    };
    let frame = serde_json::json!({
        "t": "state",
        "state": state,
        "server_ms": server.now_ms(),
    });
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

// Nota: el bucle del socket (`run_mochy_socket`) y el upgrade HTTP viven en
// `http.rs` junto al resto de upgrades WebSocket del servidor.
