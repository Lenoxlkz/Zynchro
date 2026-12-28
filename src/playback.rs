use crate::{
    client::{Client, broadcast_with},
    config::*,
    model::{FeatureFlags, QueueRecord, RoomState, TrackRecord},
    policy::{UaTier, policy_playback_action, policy_state},
    server::{AppResult, RequestContext, RoomInner, Server, decode, error},
    validation::*,
    wire::{self, DecodedRequest, PlaybackAction, pb},
};
use prost::Message as _;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

pub(crate) fn broadcast_playback(clients: &[Arc<Client>], payload: &PlaybackAction) {
    broadcast_with(clients, MSG_TYPE_SYNC_PLAYBACK, |client| {
        wire::encode_playback_action(&policy_playback_action(
            payload,
            client.tier,
            &client.policy.advert_title,
        ))
    });
}
pub(crate) fn send_playback(client: &Client, payload: &PlaybackAction) -> bool {
    client.send_payload(
        MSG_TYPE_SYNC_PLAYBACK,
        wire::encode_playback_action(&policy_playback_action(
            payload,
            client.tier,
            &client.policy.advert_title,
        )),
        0,
    )
}
pub(crate) fn send_sync(client: &Client, state: &RoomState, request_id: u64) -> bool {
    client.send_payload(
        MSG_TYPE_SYNC_STATE,
        wire::encode_sync_state(&policy_state(
            state,
            client.tier,
            &client.policy.advert_title,
        )),
        request_id,
    )
}
pub(crate) fn policy_queue_snapshot(client: &Client, state: &RoomState) {
    if matches!(client.tier, UaTier::Advert | UaTier::Rickroll) {
        send_playback(
            client,
            &PlaybackAction {
                action: ACTION_SYNC_QUEUE.into(),
                track_id: state
                    .current_track()
                    .map_or_else(String::new, |t| t.id().to_owned()),
                queue: (!state.queue().is_empty()).then(|| state.queue().clone()),
                position: state.position,
                server_time: state.last_update,
                revision: state.revision,
                ..PlaybackAction::default()
            },
        );
    }
}
fn require_track(inner: &RoomInner, track_id: &mut String) -> AppResult {
    if let Some(track) = inner.state.current_track() {
        if track_id.is_empty() {
            *track_id = track.id().to_owned();
        } else if *track_id != track.id() {
            return Err(error(
                "stale_track",
                "Playback action targets a stale track",
            ));
        }
    }
    Ok(())
}
fn mutate(
    inner: &mut RoomInner,
    mut p: pb::PlaybackActionPayload,
    now: i64,
    client: &Client,
    is_host: bool,
) -> AppResult<Option<PlaybackAction>> {
    // `host_sequence` es solo del anfitrión (ronda 19): un invitado en
    // democracia controla directo, pero su secuencia se ignora — antes
    // un invitado con host_sequence=u64::MAX envenenaba la sala y el
    // anfitrión quedaba en `stale_action` para siempre.
    if is_host && p.host_sequence > 0 && p.host_sequence <= inner.last_host_sequence {
        return Err(error(
            "stale_action",
            "Playback action is older than one already applied",
        ));
    }
    let mut track_info = None;
    // Acciones que cambian la cola upcoming: el broadcast adjunta la cola
    // resultante (con `replace_queue` para que una cola vacía también se
    // entienda como reemplazo y no como «sin cambios»).
    let queue_action = matches!(
        p.action.as_str(),
        ACTION_CHANGE_TRACK
            | ACTION_SKIP_NEXT
            | ACTION_SKIP_PREV
            | ACTION_QUEUE_ADD
            | ACTION_QUEUE_REMOVE
            | ACTION_QUEUE_CLEAR
            | ACTION_SYNC_QUEUE
    );
    match p.action.as_str() {
        ACTION_PLAY | ACTION_PAUSE | ACTION_SEEK => {
            if p.action == ACTION_PLAY && inner.state.current_track().is_none() {
                return Err(error("no_track", "Cannot play without a track"));
            }
            if p.position < 0 {
                return Err(error("invalid_position", "Position cannot be negative"));
            }
            require_track(inner, &mut p.track_id)?;
            // Compensación de tránsito (ronda 21): también en PAUSE si
            // sonaba — la posición muestreada al capturar siguió
            // avanzando hasta llegar aquí; sin esto cada pausa rebobinaba
            // el tránsito. `captured_at` se valida contra revisión y
            // ancla: una muestra anterior a la última mutación (replay)
            // o futura no compensa nada, y el techo bajó a 5 s.
            let was_playing = inner.state.is_playing;
            if p.action == ACTION_PLAY || was_playing {
                let captured = p.captured_at_server_time;
                let revision_ok = p.revision == 0 || p.revision == inner.state.revision;
                let captured_ok = captured > 0
                    && captured <= now
                    && revision_ok
                    && (captured >= inner.state.last_update.saturating_sub(1_000)
                        || p.revision == inner.state.revision);
                if captured == 0 {
                    p.position = compensate_action_transit(
                        p.position,
                        0,
                        now,
                        client.rtt_ms.load(Ordering::Relaxed),
                    );
                } else if captured_ok {
                    p.position = compensate_action_transit(
                        p.position,
                        captured,
                        now,
                        client.rtt_ms.load(Ordering::Relaxed),
                    );
                }
            }
            if p.action == ACTION_PLAY {
                inner.state.is_playing = true;
            } else if p.action == ACTION_PAUSE {
                inner.state.is_playing = false;
            }
            inner.state.position = clamp_position_for_track(
                p.position,
                inner.state.current_track().map(|t| t.info().duration),
            );
            // Lead común de 350 ms (ronda 21) en play/seek: ancla futura
            // con la posición objetivo en ese instante; cada cara la
            // comunica tal cual o re-anclada a `now` con la posición
            // viva (objetivo − lead), que es la misma línea de tiempo.
            // La pausa no lleva lead: parar es inmediato.
            inner.state.last_update = if p.action == ACTION_PAUSE {
                now
            } else {
                now.saturating_add(PLAYBACK_LEAD_MS)
            };
        }
        ACTION_CHANGE_TRACK => {
            let track = p.track_info.take().ok_or_else(|| {
                error(
                    "missing_track_info",
                    "Track info is required for track change",
                )
            })?;
            let track = TrackRecord::new(track.into())
                .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))?;
            let replacement = !p.queue.is_empty() || p.replace_queue;
            // La cola del núcleo es SOLO upcoming (la actual va aparte, como
            // dice el propio .proto en `replace_queue`). Sin reemplazo
            // explícito, cambiar de pista no borra la cola: si la pista
            // nueva estaba esperando, se consume su primera copia y todo lo
            // anterior a ella (saltar a una pista posterior convierte las
            // intermedias en historial, que el modelo upcoming no guarda).
            // Excepción: un setTrack BitChord/Mochy de la misma pista que
            // suena es reinicio/repeat — su setQueue previo ya ancló la
            // upcoming tras la actual — y no debe comerse la copia
            // duplicada que espera su turno. En Metrolist, en cambio, un
            // change_track al mismo id ES el avance a la siguiente copia
            // (semántica upstream) y sí la consume.
            let same_as_current = inner
                .state
                .current_track()
                .is_some_and(|t| t.id() == track.id())
                && (client.is_bitchord() || client.is_mochy());
            let queue = if replacement {
                QueueRecord::new(sanitize_queue(p.queue.into_iter().map(Into::into)))
            } else if !same_as_current
                && let Some(index) = inner
                    .state
                    .queue()
                    .iter()
                    .position(|t| t.id() == track.id())
            {
                QueueRecord::new(inner.state.queue()[index + 1..].to_vec())
            } else {
                inner.state.queue().clone()
            };
            if queue.wire_size() > MAX_QUEUE_BYTES {
                return Err(error("queue_too_large", "Queue is too large"));
            }
            inner.state.set_queue(queue);
            if replacement {
                inner.state.queue_title = p.queue_title;
            }
            inner.state.set_current_track(Some(track.clone()));
            // Mochy/BitChord publican el cambio con la posición a la que
            // debe sonar (play con positionMs); Metrolist siempre arranca
            // en 0 en su change_track (semántica upstream).
            inner.state.position = if client.is_mochy() || client.is_bitchord() {
                clamp_position_for_track(p.position, Some(track.info().duration))
            } else {
                0
            };
            inner.state.is_playing = false;
            // Lead también en cambio de pista: el PLAY encadenado (o la
            // barrera Mochy) re-ancla sobre esta misma línea.
            inner.state.last_update = now.saturating_add(PLAYBACK_LEAD_MS);
            p.track_id = track.id().to_owned();
            track_info = Some(track);
        }
        ACTION_SKIP_NEXT | ACTION_SKIP_PREV => {
            // Modelo upcoming: la cola guarda solo lo que viene después de
            // la actual. `skip_next` consume la cabeza de la upcoming y la
            // convierte en actual (la actual anterior sale del modelo: no
            // hay historial). `skip_prev` no tiene destino en este modelo
            // — el historial es la pérdida aceptada del upcoming — y
            // rebota con `end_of_queue` visible en vez de fingir un salto.
            // (Antes el salto dejaba la pista destino DENTRO de la cola,
            // como si la cola incluyera la actual al estilo BitChord Go, y
            // cada protocolo leía una cola distinta.)
            if p.action == ACTION_SKIP_PREV {
                return Err(error(
                    "end_of_queue",
                    "Already at the beginning of the queue.",
                ));
            }
            let Some(track) = inner.state.queue().first().cloned() else {
                return Err(error("end_of_queue", "Already at the end of the queue."));
            };
            let rest = inner.state.queue()[1..].to_vec();
            inner.state.set_queue(QueueRecord::new(rest));
            inner.state.set_current_track(Some(track.clone()));
            inner.state.position = 0;
            inner.state.is_playing = false;
            inner.state.last_update = now.saturating_add(PLAYBACK_LEAD_MS);
            p.track_id = track.id().to_owned();
            track_info = Some(track);
        }
        ACTION_QUEUE_ADD => {
            let track = p.track_info.take().ok_or_else(|| {
                error("missing_track_info", "Track info is required for queue add")
            })?;
            let track = TrackRecord::new(track.into())
                .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))?;
            if inner.state.queue().len() >= MAX_QUEUE_SIZE {
                return Err(error("queue_full", "Queue is full"));
            }
            // Duplicados permitidos en la upcoming (ronda 18): encolar dos
            // veces la misma canción — o la que está sonando — es intención
            // válida en BitChord («queueing a song twice is allowed», Go) y
            // la cola Metrolist ya los representaba vía `sync_queue`. La
            // deduplicación vive donde toca: sugerencias (una por usuario y
            // pista) y el filtro anti-duplicado de AutoPlay del adaptador
            // BitChord. Antes esto rebotaba con `duplicate_track`.
            if inner
                .state
                .queue()
                .wire_size()
                .saturating_add(track.wire_cost())
                > MAX_QUEUE_BYTES
            {
                return Err(error("queue_too_large", "Queue is too large"));
            }
            let mut queue = inner.state.queue().tracks().to_vec();
            if p.insert_next {
                queue.insert(0, track.clone());
            } else {
                queue.push(track.clone());
            }
            inner.state.set_queue(QueueRecord::new(queue));
            track_info = Some(track);
        }
        ACTION_QUEUE_REMOVE => {
            if p.track_id.is_empty() {
                return Err(error(
                    "missing_track_id",
                    "Track ID is required for queue remove",
                ));
            }
            // Una sola copia: la primera de la upcoming. La actual nunca
            // está en la cola, así que quitar «la que suena» solo puede
            // quitar una copia futura, no parar la reproducción. Si no
            // está, no-op (semántica Metrolist heredada; el adaptador
            // BitChord valida antes y devuelve `not_found` visible).
            let mut queue = inner.state.queue().tracks().to_vec();
            if let Some(index) = queue.iter().position(|t| t.id() == p.track_id) {
                queue.remove(index);
            }
            inner.state.set_queue(QueueRecord::new(queue));
        }
        ACTION_QUEUE_CLEAR => inner.state.set_queue(QueueRecord::new(Vec::new())),
        ACTION_SYNC_QUEUE => {
            let queue = QueueRecord::new(sanitize_queue(p.queue.into_iter().map(Into::into)));
            if queue.wire_size() > MAX_QUEUE_BYTES {
                return Err(error("queue_too_large", "Queue is too large"));
            }
            inner.state.set_queue(queue);
            inner.state.queue_title = p.queue_title;
        }
        ACTION_UPDATE_TRACK => {
            let track = p
                .track_info
                .take()
                .and_then(|t| TrackRecord::new(t.into()))
                .ok_or_else(|| error("invalid_track_info", "Track info is required"))?;
            if inner
                .state
                .current_track()
                .is_none_or(|t| t.id() != track.id())
            {
                return Err(error("stale_track", "Track update targets a stale track"));
            }
            p.track_id = track.id().to_owned();
            inner.state.set_current_track(Some(track.clone()));
            track_info = Some(track);
        }
        ACTION_SET_VOLUME => {
            if !p.volume.is_finite() || !(0.0..=1.0).contains(&p.volume) {
                return Err(error("invalid_volume", "Volume must be between 0 and 1"));
            }
            inner.state.volume = f64::from(p.volume);
        }
        action => return Err(error("unknown_action", format!("Unknown action: {action}"))),
    }
    if is_host && p.host_sequence > 0 {
        inner.last_host_sequence = p.host_sequence;
    }
    inner.state.revision = inner.state.revision.wrapping_add(1);
    if matches!(
        p.action.as_str(),
        ACTION_CHANGE_TRACK | ACTION_SKIP_NEXT | ACTION_SKIP_PREV
    ) {
        // El salto también cambia la pista: sin esto, el `buffer_ready`
        // del invitado Metrolist rebotaba con `stale_track` tras un next.
        inner.track_revision = inner.state.revision;
    }
    // Acciones con ancla (play/pausa/seek/cambio/salto) difunden el par
    // (posición objetivo, ancla) tal cual — con lead, `server_time` va
    // 350 ms en el futuro y el cliente extrapola hasta la objetivo. El
    // resto difunde la posición viva re-anclada a `now`.
    let anchored = matches!(
        p.action.as_str(),
        ACTION_PLAY
            | ACTION_PAUSE
            | ACTION_SEEK
            | ACTION_CHANGE_TRACK
            | ACTION_SKIP_NEXT
            | ACTION_SKIP_PREV
    );
    // Speed (ronda 23): si controla una cara sin speed (Metrolist/
    // BitChord)  la sala vuelve a 1× — la posición
    // que trae ese actor ya está en su línea 1× y mantener la speed
    // Mochy haría divergir a todos tras su acción.
    if !client.is_mochy()
        && matches!(
            p.action.as_str(),
            ACTION_PLAY | ACTION_PAUSE | ACTION_SEEK | ACTION_CHANGE_TRACK | ACTION_SKIP_NEXT
        )
        && (inner.state.speed - 1.0).abs() > f64::EPSILON
    {
        inner.state.speed = 1.0;
        if let Some(ext) = &mut inner.mochy {
            ext.speed = 1.0;
        }
    }
    // Atribución BitChord (ronda 24): updatedBy en toda mutación de
    // playback/cola; startedBy solo al elegir pista nueva.
    {
        let member_id = crate::bitchord_api::bc_member_id(inner, &client.id());
        inner.bc.updated_by = Some(member_id.clone());
        if matches!(p.action.as_str(), ACTION_CHANGE_TRACK | ACTION_SKIP_NEXT) {
            inner.bc.started_by = Some(member_id);
            inner.bc.started_by_name = Some(
                inner
                    .bc
                    .members_meta
                    .get(&client.id())
                    .map(|m| m.display_name.clone())
                    .filter(|n| !n.is_empty())
                    .unwrap_or_else(|| client.identity.read().username.clone()),
            );
        }
    }
    Ok(Some(PlaybackAction {
        action: p.action,
        track_id: p.track_id,
        position: if anchored {
            inner.state.position
        } else {
            live_playback_position(&inner.state, now)
        },
        track_info,
        insert_next: p.insert_next,
        queue: queue_action.then(|| inner.state.queue().clone()),
        queue_title: inner.state.queue_title.clone(),
        volume: inner.state.volume,
        server_time: if anchored {
            inner.state.last_update
        } else {
            now
        },
        revision: inner.state.revision,
        captured_at_server_time: 0,
        // En acciones de cola el broadcast lleva la upcoming resultante
        // completa; `replace_queue` distingue «cola vacía» de «sin cola
        // en el frame» para quien lo honre fuera de change_track.
        replace_queue: p.replace_queue || queue_action,
        origin_user_id: client.id(),
        host_sequence: 0,
    }))
}
impl Server {
    pub(crate) async fn playback_action(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        self.playback_action_with_autoplay(client, request, None)
            .await
    }

    /// Igual que `playback_action`, con los niveles `fromAutoplay` de
    /// BitChord que el protobuf no puede transportar: en `sync_queue`
    /// alineados con la cola enviada; en `change_track` un único nivel
    /// para la pista nueva. Se aplican bajo el mismo lock que la mutación,
    /// antes de difundir, así ningún frame sale con el nivel equivocado.
    pub(crate) async fn playback_action_with_autoplay(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        autoplay_hint: Option<Vec<bool>>,
    ) -> AppResult {
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        // Democracia híbrida (ronda 19): por defecto (`host_only_control`
        // false) cualquier invitado controla directo, también Metrolist.
        // Con host-only, el invitado BitChord/Mochy rebota en su adaptador
        // (o sugiere según la cara del anfitrión) y aquí queda el respaldo
        // `not_host`; el invitado Metrolist que pide una pista
        // (change_track/queue_add/skip_next) se desvía a sugerencia: banner
        // con anfitrión Metrolist, lista con Mochy, rechazo visible con
        // BitChord. El chequeo va antes del decode para no decodificar
        // colas de mensajes no autorizados, salvo el desvío Metrolist, que
        // necesita la pista del payload.
        let (is_host, host_only) = {
            let inner = room.inner.read();
            (inner.is_host(client), inner.host_only_control())
        };
        if !is_host && host_only && (client.is_bitchord() || client.is_mochy()) {
            return Err(error("not_host", "Only the host can control playback"));
        }
        let mut p = request
            .decode_playback_action()
            .map_err(|_| error("invalid_payload", "Invalid playback action payload"))?;
        if p.action.is_empty() {
            return Err(error("missing_action", "Action is required"));
        }
        if !p.track_id.is_empty() && !valid_track_id(&p.track_id) {
            return Err(error("invalid_track_id", "Track ID is invalid"));
        }
        p.queue_title = sanitize_string(&p.queue_title, MAX_TRACK_TITLE_LENGTH);
        if !is_host && host_only {
            // Invitado Metrolist en host-only: la pista pedida se sugiere.
            let suggested = match p.action.as_str() {
                ACTION_CHANGE_TRACK | ACTION_QUEUE_ADD => p.track_info.clone(),
                ACTION_SKIP_NEXT => room
                    .inner
                    .read()
                    .state
                    .queue()
                    .first()
                    .map(|t| pb::TrackInfo::from(&t.to_info())),
                _ => None,
            };
            let Some(track_info) = suggested else {
                return Err(error("not_host", "Only the host can control playback"));
            };
            let suggest = wire::DecodedRequest {
                msg_type: MSG_TYPE_SUGGEST_TRACK.into(),
                payload: pb::SuggestTrackPayload {
                    track_info: Some(track_info),
                }
                .encode_to_vec()
                .into(),
                request_id: 0,
            };
            let mut context = RequestContext {
                request_id: 0,
                replied: false,
            };
            return self.suggest_track(client, &suggest, &mut context).await;
        }
        let _gate = room.sync_gate.lock().await;
        let (payload, clients) = {
            let mut inner = room.inner.write();
            if !inner.may_control(client) {
                return Err(error("not_host", "Only the host can control playback"));
            }
            let is_host = inner.is_host(client);
            let queue_before = crate::bitchord_api::bc_queue_signature(&inner);
            let Some(mut payload) = mutate(&mut inner, p, self.now_ms(), client, is_host)? else {
                return Ok(());
            };
            if let Some(flags) = autoplay_hint {
                match payload.action.as_str() {
                    ACTION_SYNC_QUEUE if flags.len() == inner.state.queue().len() => {
                        let queue = QueueRecord::new(
                            inner
                                .state
                                .queue()
                                .tracks()
                                .iter()
                                .zip(&flags)
                                .map(|(track, flag)| track.with_from_autoplay(*flag))
                                .collect(),
                        );
                        inner.state.set_queue(queue.clone());
                        payload.queue = Some(queue);
                    }
                    ACTION_CHANGE_TRACK if flags.len() == 1 => {
                        if let Some(track) = inner.state.current_track().cloned() {
                            let track = track.with_from_autoplay(flags[0]);
                            inner.state.set_current_track(Some(track.clone()));
                            payload.track_info = Some(track);
                        }
                    }
                    _ => {}
                }
            }
            if crate::bitchord_api::bc_queue_signature(&inner) != queue_before {
                inner.bc.queue_seq = inner.bc.queue_seq.wrapping_add(1);
            }
            // Ronda 16, memoria anti-eco: cuando el núcleo aplica un cambio
            // de pista, la pista queda registrada como reproducida por el
            // emisor. La app BitChord publica el fin de una canción como
            // `setTrack` de la pista que acaba de sonar (protocolo Go); sin
            // este registro, ese eco se reinterpretaba como sugerencia y la
            // sala caía en bucle (mismas canciones reencocándose al frente
            // por la aprobación automática). Cualquier protocolo que cambia
            // de pista alimenta la misma memoria: cubre host BC, host
            // Metrolist y el auto-approve de sugerencias.
            if matches!(
                payload.action.as_str(),
                ACTION_CHANGE_TRACK | ACTION_SKIP_NEXT | ACTION_SKIP_PREV
            ) && let Some(track) = payload.track_info.as_ref()
            {
                crate::bitchord_api::remember_played(&mut inner, track.id());
            }
            self.mark_dirty(&room);
            let clients = inner
                .clients()
                .into_iter()
                .filter(|c| {
                    payload.action != ACTION_UPDATE_TRACK
                        || c.has_feature(FeatureFlags::UPDATE_TRACK)
                })
                .collect::<Vec<_>>();
            (payload, clients)
        };
        // Pausa/cambio/salto de cualquier protocolo cancela la barrera
        // Mochy en curso: su start tardío no resucita lo ya mandado
        // (ronda 20). El play Mochy abre su barrera después, con otra
        // generación.
        if matches!(
            payload.action.as_str(),
            ACTION_PAUSE | ACTION_CHANGE_TRACK | ACTION_SKIP_NEXT | ACTION_SKIP_PREV
        ) && let Some(room) = clients.iter().find_map(|c| c.room())
        {
            crate::mochy_api::mochy_cancel_barrier(&room);
        }
        broadcast_playback(&clients, &payload);
        // Sockets BitChord: el broadcast protobuf les es invisible (trama
        // binaria que su runner descarta) — se les emite `state`+`queue` en
        // el acto. Ronda 13, hallazgo 3: con anfitrión Metrolist (o Mochy
        // por el núcleo), el cambio de pista/cola solo llegaba al BitChord
        // por el heartbeat de 5 s.
        if clients.iter().any(|c| c.is_bitchord())
            && let Some(room) = clients.iter().find_map(|c| c.room())
        {
            crate::bitchord_api::notify_bc_state_and_queue(&room, self.now_ms()).await;
        }
        // Sockets Mochy: igual que BitChord — el broadcast protobuf les es
        // invisible y no tienen heartbeat. Ronda 13, hallazgo 4: un cambio
        // de pista del anfitrión BitChord/Metrolist nunca llegaba al
        // invitado Mochy en el acto (solo al refrescar la sala). El frame
        // `state` l2g lleva el rev/posición nuevos; la app Mochy atiende
        // `state` con onState.
        if clients.iter().any(|c| c.is_mochy())
            && let Some(room) = clients.iter().find_map(|c| c.room())
        {
            crate::mochy_api::broadcast_mochy_state_from(self, &room);
            // Precarga `next` desde la cola del núcleo cuando manda
            // otro protocolo (ronda 20).
            crate::mochy_api::broadcast_mochy_next_from(self, &room);
        }
        Ok(())
    }
    pub(crate) async fn buffer_ready(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::BufferReadyPayload = decode(request, "Invalid buffer ready payload")?;
        if p.track_id.is_empty() {
            return Err(error("missing_track_id", "Track ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (state, host) = {
            let inner = room.inner.read();
            if !inner.active(client) {
                return Err(error("not_in_room", "You are not an active room member"));
            }
            if inner
                .state
                .current_track()
                .is_none_or(|t| t.id() != p.track_id)
                || (p.track_revision != 0 && p.track_revision != inner.track_revision)
            {
                return Err(error(
                    "stale_track",
                    "Buffer readiness targets a stale track",
                ));
            }
            (
                inner.state.live_snapshot(self.now_ms()),
                inner.is_host(client),
            )
        };
        if !host {
            let mut payload = PlaybackAction {
                action: ACTION_SEEK.into(),
                track_id: p.track_id.clone(),
                position: state.position,
                server_time: state.last_update,
                revision: state.revision,
                ..PlaybackAction::default()
            };
            send_playback(client, &payload);
            payload.action = if state.is_playing {
                ACTION_PLAY
            } else {
                ACTION_PAUSE
            }
            .into();
            send_playback(client, &payload);
        }
        context.reply_pb(
            client,
            MSG_TYPE_BUFFER_COMPLETE,
            &pb::BufferCompletePayload {
                track_id: p.track_id,
            },
        );
        Ok(())
    }
    pub(crate) async fn request_sync(
        &self,
        client: &Arc<Client>,
        context: &mut RequestContext,
    ) -> AppResult {
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let state = {
            let inner = room.inner.read();
            if !inner.active(client) {
                return Err(error("not_in_room", "You are not an active room member"));
            }
            if !client.allow_sync_response(Instant::now()) {
                if client.has_feature(FeatureFlags::REQUEST_ID) {
                    return Err(error("sync_rate_limited", "Retry after 1000 ms"));
                }
                return Ok(());
            }
            inner.state.live_snapshot(self.now_ms())
        };
        context.replied = true;
        send_sync(client, &state, context.request_id);
        Ok(())
    }
    pub(crate) fn ping_report(
        &self,
        client: &Arc<Client>,
        p: &wire::PingReport<'_>,
        received_at: i64,
    ) -> (pb::PongPayload, Option<Arc<crate::server::Room>>) {
        let mut pong = pb::PongPayload {
            client_time: p.client_time,
            server_receive_time: received_at,
            sequence: p.sequence,
            ..pb::PongPayload::default()
        };
        let room = if p.has_position || p.has_state_hash {
            client.room()
        } else {
            None
        };
        if let Some(room) = &room {
            let inner = room.inner.read();
            if inner.active(client) {
                if p.has_position
                    && !inner.is_host(client)
                    && inner
                        .state
                        .current_track()
                        .is_some_and(|t| t.id() == p.track_id)
                {
                    let captured = if p.captured_at > 0 {
                        p.captured_at
                    } else {
                        received_at
                    };
                    let age = received_at.saturating_sub(captured);
                    // Durante el lead/barrera el ancla es futura y la
                    // muestra llega antes que ella: sigue siendo válida
                    // contra la posición objetivo sostenida (ronda 21).
                    if captured
                        >= inner
                            .state
                            .last_update
                            .saturating_sub(crate::mochy_api::MOCHY_START_LEAD_MS)
                        && (-MAX_DRIFT_SAMPLE_AGE_MS..=MAX_DRIFT_SAMPLE_AGE_MS).contains(&age)
                    {
                        // Posición capada a la duración y deriva plausible
                        // (ronda 22): una muestra rota no debe marcar
                        // válida una deriva de horas sobre la que el
                        // cliente actúe; el state_mismatch sigue reparando.
                        let duration = inner.state.current_track().map(|t| t.info().duration);
                        let reported = clamp_position_for_track(p.position, duration);
                        let drift =
                            reported.saturating_sub(live_playback_position(&inner.state, captured));
                        if drift.abs() <= 30_000 {
                            pong.drift_valid = true;
                            pong.drift_ms = drift;
                        }
                    }
                }
                if p.has_state_hash
                    && client.tier != UaTier::Rickroll
                    && p.state_hash != inner.state.state_hash()
                {
                    pong.state_mismatch = true;
                }
            }
        }
        (pong, room)
    }
    pub(crate) async fn ping(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        received_at: i64,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::PingPayload = decode(request, "Invalid ping payload")?;
        let report = wire::PingReport {
            client_time: p.client_time,
            sequence: p.sequence,
            has_position: p.has_position,
            track_id: &p.track_id,
            position: p.position,
            captured_at: p.position_captured_at_server_time,
            has_state_hash: p.has_state_hash,
            state_hash: p.state_hash,
        };
        let (pong, room) = self.ping_report(client, &report, received_at);
        let repair = pong.state_mismatch && client.allow_sync_response(Instant::now());
        context.replied = true;
        client.queue_pong(pong, context.request_id);
        if repair && let Some(room) = room {
            let _gate = room.sync_gate.lock().await;
            let state = {
                let inner = room.inner.read();
                inner
                    .active(client)
                    .then(|| inner.state.live_snapshot(self.now_ms()))
            };
            if let Some(state) = state {
                send_sync(client, &state, 0);
            }
        }
        Ok(())
    }
}
