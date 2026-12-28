//! Adaptador del protocolo BitChord (REST + WebSocket JSON) sobre el núcleo
//! agnóstico de salas de metroserver.
//!
//! El estado canónico vive en `Server`/`RoomInner` (idéntico al usado por el
//! protocolo Protobuf de Metrolist); este módulo solo traduce peticiones y
//! frames JSON. Reglas de concurrencia idénticas a las del protocolo
//! Metrolist: ninguna guarda de `registry`/`room.inner` cruza un `.await`,
//! el orden de locks es gate → registry → room.inner → cola de salida.

use crate::{
    bitchord::{
        self, ActivityFrame, ErrorFrame, IncomingFrame, JoinRequestBody, MembersFrame, PartyWire,
        PongFrame, QueueFrame, QueueWire, StateFrame, TrackWire, WelcomeFrame,
    },
    client::Client,
    codes::{alias_of, is_valid_code, normalize_code, resolve_alias},
    config::*,
    model::*,
    server::{HostFace, RoomInner, Server, error, generate_id, wall_ms},
    validation::sanitize_string,
    wire::{self, pb},
};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use prost::Message;
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

// --------------------------- Constantes BitChord ---------------------------

pub const BC_MAX_MEMBERS_DEFAULT: i64 = 5;
pub const BC_MAX_MEMBERS_MIN: i64 = 2;
pub const BC_MAX_MEMBERS_MAX: i64 = 10;
pub const BC_MAX_UPCOMING_QUEUE: usize = 25;
pub const BC_REQUEST_MAX_BYTES: usize = 16384;
pub const BC_SUBPROTOCOL: &str = "bitchord.v1";
pub const BC_TOKEN_PREFIX: &str = "bitchord.token.";
pub const BC_PLAY_LEAD_MS: i64 = PLAYBACK_LEAD_MS;
/// Límite de lectura inactiva del WS BitChord: 15 minutos, como el backend Go.
pub const BC_IDLE_TIMEOUT_MS: u64 = 900_000;
/// Cadencia del heartbeat `state` hacia sockets BitChord (paridad con Go).
pub const BC_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// Espera máxima del `POST /join` a la decisión del anfitrión Metrolist
/// (toggle «aprobar automáticamente» o banner manual) antes de responder
/// `pending: true` con el token de sesión del solicitante.
pub const BC_JOIN_DECISION_WAIT: Duration = Duration::from_secs(15);
/// Intervalo de sondeo interno mientras se espera la decisión del host.
pub const BC_JOIN_DECISION_POLL: Duration = Duration::from_millis(100);
/// Rate-limit WS BitChord (paridad Go, ronda 21): 30 frames/s en total
/// y 25 controles/s por socket; el exceso se descarta con un único
/// `error rate_limited` por ventana.
pub const BC_FRAME_RATE_LIMIT: usize = 30;
pub const BC_CONTROL_RATE_LIMIT: usize = 25;

/// Extensión de sala para el protocolo BitChord: límite de miembros por
/// sala, `hostOnlyControl`, autoplay, `queueSeq` y memoria anti-eco.
/// Persiste en redb desde la ronda 21.
#[derive(Clone, Debug, Default)]
pub struct BcRoomExt {
    pub max_members: i64,
    pub host_only_control: bool,
    pub autoplay_enabled: bool,
    pub last_activity_ms: i64,
    /// Secuencia de la cola comunicada a BitChord (`queueSeq`/`queue.seq`
    /// del Go): avanza solo cuando cambia el contenido comunicado
    /// ([actual, …upcoming]), no con cada play/pause. El cliente compara
    /// `playback.queueSeq` con su copia y pide `syncQueue` si difieren;
    /// fusionarla con la revisión general (como antes) le hacía pedir la
    /// cola tras cada control de reproducción.
    pub queue_seq: i64,
    /// Memoria anti-eco de sugerencias (ronda 16): la app BitChord publica
    /// el fin de una canción como `setTrack`+`isPlaying:true` del protocolo
    /// Go. Con anfitrión Metrolist eso se traducía a SUGERENCIA de la pista
    /// que ACABA de sonar — el toggle de aprobación automática la reencolaba
    /// al frente y la sala entraba en bucle (las mismas 2 canciones para
    /// siempre, con «sugerencias aprobadas automáticamente» que nadie pidió).
    /// Aquí viven las últimas pistas que fueron ACTUALES en la sala: en una
    /// sala sincronizada la reproducción es global (sonó para todos), así
    /// que un `setTrack` de una de ellas es eco de estado, no una intención
    /// de usuario, y no se entrega como sugerencia.
    pub played_ids: std::collections::VecDeque<String>,
    /// Metadatos reales por miembro (ronda 24): memberId aleatorio por
    /// membresía, avatar, nombre BC (hasta 80), joined/lastSeen reales.
    /// Antes se fabricaban en cada lectura con hash determinista del
    /// userId y timestamps falsos.
    pub members_meta: HashMap<String, BcMemberMeta>,
    /// Creación real de la sala (ms).
    pub created_at_ms: i64,
    /// Atribución (ronda 24, semántica Go): memberId de quien tocó
    /// playback/cola por última vez y de quien eligió la pista actual,
    /// con snapshot del nombre que sobrevive a su salida.
    pub updated_by: Option<String>,
    pub started_by: Option<String>,
    pub started_by_name: Option<String>,
}

impl BcRoomExt {
    pub fn for_new_room() -> Self {
        Self {
            max_members: BC_MAX_MEMBERS_DEFAULT,
            host_only_control: false,
            autoplay_enabled: false,
            last_activity_ms: 0,
            queue_seq: 0,
            played_ids: std::collections::VecDeque::new(),
            members_meta: HashMap::new(),
            created_at_ms: 0,
            updated_by: None,
            started_by: None,
            started_by_name: None,
        }
    }
}

/// Tamaño de la memoria anti-eco por usuario (últimas pistas reproducidas).
const BC_PLAYED_MEMORY: usize = 16;

/// Registra que `track_id` fue la pista actual de la sala (memoria
/// anti-eco de sugerencias, ronda 16).
pub(crate) fn remember_played(inner: &mut RoomInner, track_id: &str) {
    if inner
        .bc
        .played_ids
        .back()
        .is_some_and(|last| last == track_id)
    {
        return;
    }
    inner.bc.played_ids.push_back(track_id.to_owned());
    while inner.bc.played_ids.len() > BC_PLAYED_MEMORY {
        inner.bc.played_ids.pop_front();
    }
}

/// ¿Es `track_id` una pista que ya fue actual en la sala? (eco de fin de
/// canción BitChord, no una intención de sugerencia real).
pub(crate) fn has_played(inner: &RoomInner, track_id: &str) -> bool {
    inner.bc.played_ids.iter().any(|id| id == track_id)
}

type Body = Full<Bytes>;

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
    json_response(status, serde_json::to_vec(&body).unwrap_or_default())
}

fn text_error(status: StatusCode, message: &str) -> Response<Body> {
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from(format!("{message}\n"))))
        .unwrap();
    response.headers_mut().insert(
        "x-content-type-options",
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

fn bearer_token(headers: &http::HeaderMap) -> String {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .unwrap_or("")
        .trim()
        .to_string()
}

/// Error textual del handshake WS BitChord (respuesta previa al upgrade).
pub fn bc_ws_text_error(status: StatusCode, message: &str) -> Response<Body> {
    text_error(status, message)
}

/// 405 con `Allow` adecuado según el método de la ruta REST de BitChord.
pub fn bc_method_not_allowed_for(method: &Method) -> Response<Body> {
    let allow = if *method == Method::GET {
        "POST"
    } else {
        "GET"
    };
    let mut response = text_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    response
        .headers_mut()
        .insert(header::ALLOW, header::HeaderValue::from_str(allow).unwrap());
    response
}

/// Token del WS: cabecera `Authorization: Bearer` o subprotocolo
/// `bitchord.token.<hex>` (para clientes web que no pueden enviar cabeceras).
pub fn socket_token(headers: &http::HeaderMap) -> String {
    let bearer = bearer_token(headers);
    if !bearer.is_empty() {
        return bearer;
    }
    headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|h| h.to_str().ok())
        .and_then(|value| {
            value
                .split(',')
                .map(str::trim)
                .find_map(|protocol| protocol.strip_prefix(BC_TOKEN_PREFIX).map(str::to_string))
        })
        .unwrap_or_default()
}

/// Error al leer un cuerpo REST con cota.
pub(crate) enum LimitedBodyError {
    TooLarge,
    Invalid,
    Empty,
}

/// Lee un cuerpo HTTP con cota EN STREAMING (ronda 17): corta en cuanto
/// los bytes acumulados superan `limit`, sin colectar el cuerpo entero
/// antes de comprobar el tamaño (un chunked de GB se acumulaba en memoria
/// antes del 413). Content-Length declarado mayor que el límite se
/// rechaza sin leer nada.
pub(crate) async fn read_limited_body(
    request: &mut Request<hyper::body::Incoming>,
    limit: usize,
) -> Result<Bytes, LimitedBodyError> {
    use http_body_util::BodyExt;
    if let Some(declared) = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<usize>().ok())
        && declared > limit
    {
        return Err(LimitedBodyError::TooLarge);
    }
    let mut body = std::pin::pin!(request.body_mut());
    let mut collected = bytes::BytesMut::new();
    while let Some(frame) = body.as_mut().frame().await {
        let frame = frame.map_err(|_| LimitedBodyError::Invalid)?;
        if let Ok(data) = frame.into_data() {
            if collected.len().saturating_add(data.len()) > limit {
                return Err(LimitedBodyError::TooLarge);
            }
            collected.extend_from_slice(&data);
        }
    }
    if collected.is_empty() {
        return Err(LimitedBodyError::Empty);
    }
    Ok(collected.freeze())
}

async fn read_body(request: &mut Request<hyper::body::Incoming>) -> Result<Bytes, Response<Body>> {
    match read_limited_body(request, BC_REQUEST_MAX_BYTES).await {
        Ok(bytes) => Ok(bytes),
        Err(LimitedBodyError::TooLarge) => Err(json_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request_too_large",
            "Request body is too large.",
        )),
        Err(LimitedBodyError::Empty) => Err(json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_json",
            "Request body must contain one JSON object.",
        )),
        Err(LimitedBodyError::Invalid) => Err(json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_json",
            "Malformed JSON body.",
        )),
    }
}

// --------------------------- Presence / invite ---------------------------

/// Tracker de presence (ronda 25): ventana intervalo+90 s de gracia,
/// tope 200.000 instalaciones (nuevas ignoradas en silencio, como el
/// Go) y rate-limit 20/min por fuente.
#[derive(Default)]
pub struct PresenceTracker {
    entries: HashMap<String, (String, i64)>,
    sources: HashMap<String, Vec<std::time::Instant>>,
}

impl PresenceTracker {
    pub fn allow_source(&mut self, source: &str) -> bool {
        let now = std::time::Instant::now();
        let hits = self.sources.entry(source.to_owned()).or_default();
        hits.retain(|t| now.duration_since(*t) < Duration::from_secs(60));
        if hits.len() >= 20 {
            return false;
        }
        hits.push(now);
        if self.sources.len() > 10_000 {
            self.sources.retain(|_, v| !v.is_empty());
        }
        true
    }
    pub fn report(&mut self, id: &str, platform: &str, open: bool, now_ms: i64, _interval: u64) {
        if !open {
            self.entries.remove(id);
            return;
        }
        if !self.entries.contains_key(id) && self.entries.len() >= 200_000 {
            return;
        }
        self.entries
            .insert(id.to_owned(), (platform.to_owned(), now_ms));
    }
    pub fn counts(&mut self, now_ms: i64, interval_sec: u64) -> (usize, usize, usize) {
        let window = (interval_sec as i64 + 90) * 1000;
        self.entries
            .retain(|_, (_, seen)| now_ms.saturating_sub(*seen) <= window);
        let mut counts = (0, 0, 0);
        for (platform, _) in self.entries.values() {
            match platform.as_str() {
                "android" => counts.0 += 1,
                "pc" => counts.1 += 1,
                _ => counts.2 += 1,
            }
        }
        counts
    }
}

fn valid_presence_uuid(id: &str) -> bool {
    let parts: Vec<&str> = id.split('-').collect();
    parts.len() == 5
        && [8, 4, 4, 4, 12]
            .iter()
            .zip(&parts)
            .all(|(len, part)| part.len() == *len && part.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn html_escape(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn url_escape(raw: &str) -> String {
    let mut out = String::new();
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Landing `/invite/{code}`: activo con deep link (intent en Android,
/// scheme en el resto, auto-lanzamiento a los 100 ms) o inactivo.
fn invite_html(code: &str, active: Option<(usize, Option<String>)>, origin: &str) -> String {
    let code_esc = html_escape(code);
    let server = url_escape(origin);
    match active {
        Some((members, track)) => {
            let track_line = track
                .map(|t| format!("<p>🎵 {}</p>", html_escape(&t)))
                .unwrap_or_default();
            format!(
                "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
<title>Join party {code_esc} on BitChord</title></head><body>\
<p>Listen Together • {members} in party</p>\
<h1>{code_esc}</h1>{track_line}\
<p><a id=\"join\" href=\"intent://party/{code_esc}?server={server}#Intent;scheme=bitchord;end\">Join Party in BitChord</a></p>\
<p><a href=\"https://github.com/TeamBitChord/BitChord/releases\">Get BitChord</a></p>\
<script>setTimeout(function(){{var a=/Android/i.test(navigator.userAgent);\
window.location=a?\"intent://party/{code_esc}?server={server}#Intent;scheme=bitchord;end\"\
:\"bitchord://party/{code_esc}?server={server}\";}},100);</script>\
</body></html>"
            )
        }
        None => format!(
            "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
<title>Party Not Found</title></head><body>\
<p>Party Inactive</p><h1>Party Not Found</h1>\
<p>The party {code_esc} is not active.</p>\
<p><a href=\"https://github.com/TeamBitChord/BitChord/releases\">Get BitChord</a></p>\
</body></html>"
        ),
    }
}

// --------------------------- Metadatos por miembro ---------------------------

/// Metadatos por miembro que el protocolo BitChord necesita pero el núcleo
/// no guarda (avatar, joinedAt, memberId corto). Se mantiene en memoria
/// dentro del propio cliente (guard del identity), como el backend Go.
#[derive(Clone, Debug, Default)]
pub struct BcMemberMeta {
    pub member_id: String,
    pub avatar_url: Option<String>,
    pub display_name: String,
    pub device_id: String,
    pub joined_at_ms: i64,
    pub last_seen_ms: i64,
}

impl BcMemberMeta {
    pub fn new(now_ms: i64, avatar: Option<String>, display_name: &str) -> Self {
        // memberId aleatorio de 64 bits en hex por membresía, como el
        // `randomHex(8)` del Go: no determinista entre salas ni
        // predecible desde el userId (ronda 24).
        let mut bytes = [0u8; 8];
        let _ = getrandom::fill(&mut bytes);
        Self {
            member_id: bytes.iter().map(|b| format!("{b:02x}")).collect(),
            avatar_url: avatar,
            display_name: display_name.to_owned(),
            device_id: String::new(),
            joined_at_ms: now_ms,
            last_seen_ms: now_ms,
        }
    }
    /// Fallback solo para salas restauradas de bases sin metas: hash
    /// determinista hasta que el miembro vuelve y se le crea meta real.
    pub fn legacy_for_user(user_id: &str, joined_at_ms: i64) -> Self {
        let hash = user_id
            .bytes()
            .fold(0u64, |h, b| h.wrapping_mul(31).wrapping_add(b as u64));
        Self {
            member_id: format!("{hash:016x}"),
            joined_at_ms,
            last_seen_ms: joined_at_ms,
            ..Self::default()
        }
    }
}

/// Garantiza la meta real de un miembro (join/create/aprobación de
/// cualquier protocolo) y actualiza avatar/nombre/device si llegan.
pub(crate) fn ensure_bc_meta(
    inner: &mut RoomInner,
    user_id: &str,
    now_ms: i64,
    display_name: Option<&str>,
    avatar: Option<Option<String>>,
    device_id: Option<&str>,
) {
    if inner.bc.created_at_ms == 0 {
        inner.bc.created_at_ms = now_ms;
    }
    let meta = inner
        .bc
        .members_meta
        .entry(user_id.to_owned())
        .or_insert_with(|| BcMemberMeta::new(now_ms, None, display_name.unwrap_or_default()));
    meta.last_seen_ms = now_ms;
    if let Some(name) = display_name.filter(|n| !n.is_empty()) {
        meta.display_name = name.to_owned();
    }
    if let Some(avatar) = avatar {
        meta.avatar_url = avatar;
    }
    if let Some(device) = device_id.filter(|d| !d.is_empty()) {
        meta.device_id = device.to_owned();
    }
}

/// memberId comunicado para un user_id (meta real o fallback legacy).
pub(crate) fn bc_member_id(inner: &RoomInner, user_id: &str) -> String {
    inner
        .bc
        .members_meta
        .get(user_id)
        .map(|m| m.member_id.clone())
        .unwrap_or_else(|| BcMemberMeta::legacy_for_user(user_id, 0).member_id)
}

// --------------------------- Snapshot → wire JSON ---------------------------

/// Contrato de cola comunicado a BitChord (ronda 18).
///
/// El núcleo guarda SOLO upcoming (la actual va aparte); el cliente
/// BitChord espera historial+actual+upcoming con un índice
/// (`PartyQueueReading.kt`: lo que viene es `items` tras el índice de la
/// pista actual; `PartySync.reconcileQueue` aplica ese sufijo como su
/// upcoming local). La proyección coherente del modelo upcoming es:
///
/// - con pista actual: `items = [actual, …upcoming]`, `index = 0`,
///   `queueIndex = 0`, `queueLength = items.len()`;
/// - sin pista actual: `items = […upcoming]`, `index = -1`.
///
/// Así el sufijo tras el índice es exactamente la upcoming del núcleo,
/// `queueIndex` nunca es −1 sonando una pista, y el cliente no muestra
/// historial fantasma. La upcoming comunicada se capa a
/// `BC_MAX_UPCOMING_QUEUE` (25, el `MAX_PARTY_UPCOMING_QUEUE` del cliente
/// y el `MaxUpcomingQueue` del Go): una cola Metrolist más larga se ve
/// truncada en BitChord pero el núcleo la conserva entera hasta que un
/// `setQueue` BitChord la reemplace. El historial y `previous` son la
/// pérdida aceptada del modelo upcoming.
fn communicated_queue(inner: &RoomInner) -> Vec<std::sync::Arc<TrackRecord>> {
    let mut items = Vec::with_capacity(BC_MAX_UPCOMING_QUEUE + 1);
    if let Some(current) = inner.state.current_track() {
        items.push(current.clone());
    }
    items.extend(
        inner
            .state
            .queue()
            .tracks()
            .iter()
            .take(BC_MAX_UPCOMING_QUEUE)
            .cloned(),
    );
    items
}

/// Firma del contenido comunicado (ids + nivel AutoPlay), para avanzar
/// `queue_seq` solo cuando la cola que ve BitChord cambia de verdad.
pub(crate) fn bc_queue_signature(inner: &RoomInner) -> Vec<(String, bool)> {
    communicated_queue(inner)
        .iter()
        .map(|t| (t.id().to_owned(), t.from_autoplay()))
        .collect()
}

fn playback_wire(inner: &RoomInner, now_ms: i64) -> bitchord::PlaybackWire {
    let state = &inner.state;
    // Posición viva al instante del frame: el cliente BitChord computa
    // `want = positionMs + (serverNow - anchorMs)` (PartySync.kt), así que
    // `position_ms` debe anclarse exactamente a `anchor_ms`. Antes se
    // enviaba el par (position, last_update) del último action sin
    // recalcular: cada heartbeat llegaba con una posición ya recorrida y el
    // cliente retrocedía el playhead de forma audible cada 5 s.
    let live = state.live_snapshot(now_ms);
    // Con ancla futura (lead de 350 ms, ronda 21) se comunica el par
    // (posición objetivo, ancla) tal cual: el cliente extrapola
    // `positionMs + serverNow - anchorMs` y llega a la objetivo justo
    // en el ancla. El heartbeat posterior re-ancla a `now` con la
    // posición viva, que nunca camina atrás de esa línea.
    let (position_ms, anchor_ms) = if state.is_playing && state.last_update > now_ms {
        (state.position.max(0), state.last_update)
    } else {
        (live.position, now_ms)
    };
    // Contrato comunicado (ver `communicated_queue`): con pista sonando el
    // índice es 0 y la longitud incluye la actual; nunca −1 con pista.
    let has_track = state.current_track().is_some();
    let queue_index = if has_track { 0 } else { -1 };
    let queue_length = communicated_queue(inner).len() as i64;
    bitchord::PlaybackWire {
        seq: state.revision as i64,
        track: state.current_track().map(TrackWire::from_core),
        queue_seq: inner.bc.queue_seq,
        queue_index,
        queue_length,
        is_playing: state.is_playing,
        position_ms,
        anchor_ms,
        effective_position_ms: live.position,
        updated_by: inner.bc.updated_by.clone(),
        started_by: inner.bc.started_by.clone(),
        started_by_name: inner.bc.started_by_name.clone(),
        autoplay_enabled: inner.bc.autoplay_enabled,
        updated_at_ms: state.last_update,
    }
}

fn queue_wire(inner: &RoomInner) -> QueueWire {
    QueueWire {
        seq: inner.bc.queue_seq,
        index: if inner.state.current_track().is_some() {
            0
        } else {
            -1
        },
        items: communicated_queue(inner)
            .iter()
            .map(TrackWire::from_core)
            .collect(),
    }
}

fn members_wire(
    inner: &RoomInner,
    metas: &HashMap<String, BcMemberMeta>,
) -> Vec<bitchord::MemberWire> {
    inner
        .state
        .users
        .iter()
        .map(|u| bitchord::MemberWire {
            member_id: metas
                .get(&u.user_id)
                .map(|m| m.member_id.clone())
                .unwrap_or_default(),
            user_id: u.user_id.clone(),
            display_name: metas
                .get(&u.user_id)
                .map(|m| m.display_name.clone())
                .filter(|n| !n.is_empty())
                .unwrap_or_else(|| u.username.clone()),
            avatar_url: metas.get(&u.user_id).and_then(|m| m.avatar_url.clone()),
            is_host: u.is_host,
            connected: u.is_connected,
            joined_at_ms: metas
                .get(&u.user_id)
                .map(|m| m.joined_at_ms)
                .unwrap_or_default(),
            last_seen_ms: metas
                .get(&u.user_id)
                .map(|m| m.last_seen_ms)
                .unwrap_or_default(),
        })
        .collect()
}

fn party_wire(inner: &RoomInner, metas: &HashMap<String, BcMemberMeta>, now_ms: i64) -> PartyWire {
    PartyWire {
        // BitChord exige ver 6 caracteres en `party.code` (su UI los
        // muestra tal cual); el canónico completo viaja en `fullCode`.
        code: alias_of(&inner.state.room_code).to_string(),
        full_code: inner.state.room_code.clone(),
        created_at_ms: if inner.bc.created_at_ms > 0 {
            inner.bc.created_at_ms
        } else {
            metas
                .values()
                .map(|m| m.joined_at_ms)
                .filter(|t| *t > 0)
                .min()
                .unwrap_or(now_ms)
        },
        max_members: effective_max_members(inner),
        host_only_control: inner.bc.host_only_control,
        members: members_wire(inner, metas),
        playback: playback_wire(inner, now_ms),
        queue: queue_wire(inner),
        server_ms: now_ms,
    }
}

/// Límite de miembros efectivo: la extensión BitChord (2–10) nunca puede
/// superar el tope global de conexiones por sala del servidor. `0` significa
/// sala creada por Metrolist sin extensión → tope global.
pub fn effective_max_members(inner: &RoomInner) -> i64 {
    // Cupo efectivo = el menor de los cupos vigentes: BitChord
    // (maxMembers 2–10 si la sala lo fijó) y Mochy (`size` 2–6 solo si
    // la sala nació Mochy o su anfitrión Mochy lo fijó vía settings,
    // ronda 20; una sala nacida en otro protocolo no se capa
    // retroactivamente por el size de presentación).
    let mut cap = MAX_CLIENTS_PER_ROOM as i64;
    if inner.bc.max_members > 0 {
        cap = cap.min(
            inner
                .bc
                .max_members
                .clamp(BC_MAX_MEMBERS_MIN, MAX_CLIENTS_PER_ROOM as i64),
        );
    }
    if let Some(ext) = &inner.mochy
        && ext.size_cap
    {
        cap = cap.min(ext.size.clamp(2, crate::mochy_api::MOCHY_MAX_ROOM_SIZE));
    }
    cap
}

// ------------------------------ REST endpoints ------------------------------

/// Resuelve un código de entrada BitChord (alias de 6 o canónico de 8) a la
/// sala viva: normaliza, valida y desambigua el prefijo entre las salas
/// registradas. `None` ⇒ 404 `no_such_party` / 401 según el flujo.
fn resolve_room(
    registry: &crate::server::Registry,
    raw_code: &str,
) -> Option<(String, std::sync::Arc<crate::server::Room>)> {
    let normalized = normalize_code(raw_code);
    if !is_valid_code(&normalized) {
        return None;
    }
    let canonical = resolve_alias(&normalized, registry.rooms.keys().map(String::as_str))?;
    let room = registry.rooms.get(&canonical).cloned()?;
    Some((canonical, room))
}

impl Server {
    /// `GET /healthz` → `{"ok":true,"serverMs":<ms>}`
    pub fn bc_healthz(&self) -> Response<Body> {
        let body = serde_json::json!({ "ok": true, "serverMs": self.now_ms() });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// `GET /api/time` → `{"serverMs":<ms>}`
    pub fn bc_time(&self) -> Response<Body> {
        let body = serde_json::json!({ "serverMs": self.now_ms() });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// `POST /api/presence` como el Go (ronda 25): ping de instalación
    /// por plataforma. Android lo trae deshabilitado y apuntando al
    /// oficial, así que aquí sirve a web/PC/futuro. Orden Go:
    /// rate-limit → decode → id UUID → platform → open → Origin
    /// (browser exige Origin permitido; nativo exige Origin ausente).
    pub async fn bc_presence(
        self: &Arc<Self>,
        request: &mut Request<hyper::body::Incoming>,
        source: String,
    ) -> Response<Body> {
        {
            let mut tracker = self.presence.lock();
            if !tracker.allow_source(&source) {
                return json_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limited",
                    "Too many presence reports.",
                );
            }
        }
        let bytes = match read_limited_body(request, BC_REQUEST_MAX_BYTES).await {
            Ok(bytes) => bytes,
            Err(LimitedBodyError::TooLarge) => {
                return json_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request_too_large",
                    "Request body is too large.",
                );
            }
            Err(_) => {
                return json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_json",
                    "Malformed JSON body.",
                );
            }
        };
        let Ok(body) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_json",
                "Malformed JSON body.",
            );
        };
        if !body.is_object() {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_json",
                "Malformed JSON body.",
            );
        }
        let id = body["id"].as_str().unwrap_or_default();
        if !valid_presence_uuid(id) {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_id",
                "id must be a UUID.",
            );
        }
        let platform = body["platform"].as_str().unwrap_or_default();
        if !matches!(platform, "android" | "pc" | "browser") {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_platform",
                "platform must be android, pc or browser.",
            );
        }
        let Some(open) = body["open"].as_bool() else {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_open",
                "open must be a boolean.",
            );
        };
        let origin = request
            .headers()
            .get(header::ORIGIN)
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default();
        let origin_ok = if platform == "browser" {
            !origin.is_empty() && self.config.allowed_origins.iter().any(|o| o == origin)
        } else {
            origin.is_empty()
        };
        if !origin_ok {
            return json_error(
                StatusCode::FORBIDDEN,
                "origin_not_allowed",
                "Origin not allowed.",
            );
        }
        self.presence.lock().report(
            id,
            platform,
            open,
            self.now_ms(),
            self.config.presence_interval_sec,
        );
        let body = serde_json::json!({ "intervalSec": self.config.presence_interval_sec });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// `GET /api/stats/live` como el Go, con ACAO `*` y cache 15 s.
    /// Desviación menor: conteos al momento de leer (el Go publica en
    /// sweep de 15 s y `updatedAt` puede ser 0 al arrancar).
    pub fn bc_stats_live(&self) -> Response<Body> {
        let (android, pc, browser) = self
            .presence
            .lock()
            .counts(self.now_ms(), self.config.presence_interval_sec);
        let body = serde_json::json!({
            "online": android + pc + browser,
            "android": android,
            "pc": pc,
            "browser": browser,
            "updatedAt": self.now_ms(),
        });
        let mut response = json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap());
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            header::HeaderValue::from_static("*"),
        );
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("public, max-age=15"),
        );
        response
    }

    /// `GET /api/stats/live/badge.svg` shields for-the-badge como el Go.
    pub fn bc_stats_badge(&self) -> Response<Body> {
        let (android, pc, browser) = self
            .presence
            .lock()
            .counts(self.now_ms(), self.config.presence_interval_sec);
        let value = (android + pc + browser).to_string();
        let width = 124.25 + 8.25 * value.len() as f64 + 24.0;
        let svg = format!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{width}\" height=\"28\" role=\"img\" aria-label=\"LISTENING NOW: {value}\">\
<title>LISTENING NOW: {value}</title>\
<rect width=\"124.25\" height=\"28\" fill=\"#0d1117\"/>\
<rect x=\"124.25\" width=\"{}\" height=\"28\" fill=\"#fb4f67\"/>\
<text x=\"62.125\" y=\"18\" fill=\"#fff\" font-family=\"Verdana,Geneva,DejaVu Sans,sans-serif\" font-size=\"11\" text-anchor=\"middle\">LISTENING NOW</text>\
<text x=\"{}\" y=\"18\" fill=\"#fff\" font-family=\"Verdana,Geneva,DejaVu Sans,sans-serif\" font-size=\"11\" text-anchor=\"middle\">{value}</text></svg>",
            width - 124.25,
            124.25 + (width - 124.25) / 2.0
        );
        let mut response = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "image/svg+xml;charset=utf-8")
            .body(Full::new(Bytes::from(svg)))
            .unwrap();
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            header::HeaderValue::from_static("*"),
        );
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-cache, no-store, must-revalidate, max-age=0"),
        );
        response
    }

    /// `GET /invite/{code}`: landing HTML de compartir con servidor
    /// custom (el enlace que genera la app). Acepta alias de 6 y
    /// canónico de 8; el deep link lleva el alias de 6 + `?server=`.
    pub fn bc_invite(
        &self,
        raw_code: &str,
        request: &Request<hyper::body::Incoming>,
    ) -> Response<Body> {
        let normalized = normalize_code(raw_code);
        let origin = if !self.config.public_origin.is_empty() {
            self.config.public_origin.clone()
        } else {
            let host = request
                .headers()
                .get(header::HOST)
                .and_then(|h| h.to_str().ok())
                .unwrap_or("localhost");
            let proto = request
                .headers()
                .get("x-forwarded-proto")
                .and_then(|h| h.to_str().ok())
                .map(str::trim)
                .filter(|p| *p == "https" || *p == "http")
                .unwrap_or("http");
            format!("{proto}://{host}")
        };
        let html = |status: StatusCode, body: String| {
            let mut response = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
                .body(Full::new(Bytes::from(body)))
                .unwrap();
            response.headers_mut().insert(
                "x-content-type-options",
                header::HeaderValue::from_static("nosniff"),
            );
            response
        };
        if normalized.len() != 6 && normalized.len() != 8 {
            return html(
                StatusCode::BAD_REQUEST,
                invite_html(raw_code, None, &origin),
            );
        }
        let resolved = {
            let registry = self.registry.read();
            resolve_room(&registry, raw_code)
        };
        let Some((code, room)) = resolved else {
            return html(
                StatusCode::NOT_FOUND,
                invite_html(&normalized, None, &origin),
            );
        };
        let (members, track_line) = {
            let inner = room.inner.read();
            let track = inner.state.current_track().map(|t| {
                let info = t.info();
                if info.artist.is_empty() {
                    info.title.clone()
                } else {
                    format!("{} - {}", info.title, info.artist)
                }
            });
            (inner.state.users.len(), track)
        };
        html(
            StatusCode::OK,
            invite_html(alias_of(&code), Some((members, track_line)), &origin),
        )
    }

    /// `POST /api/parties` — crea la sala en el núcleo y devuelve el token.
    pub async fn bc_create_party(
        self: &Arc<Self>,
        request: &mut Request<hyper::body::Incoming>,
        source: String,
    ) -> Response<Body> {
        let bytes = match read_body(request).await {
            Ok(bytes) => bytes,
            Err(response) => return response,
        };
        let body = match JoinRequestBody::parse(&bytes) {
            Ok(body) => body,
            Err(message) => {
                return json_error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_json", &message);
            }
        };
        let valid = match validate_join_body(&body) {
            Ok(valid) => valid,
            Err(message) => {
                return json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "validation_error",
                    message,
                );
            }
        };
        let display_name = valid.display_name.clone();
        // userId de create preservado como el Go (ronda 24): antes se
        // generaba uno y el `you.userId` no era el del dispositivo.
        let client = match self.bc_client_for_rest(
            &display_name,
            valid.avatar_url.clone(),
            Some(&valid.user_id),
            &source,
        ) {
            Some(client) => client,
            None => {
                return json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_full",
                    "The party server is busy. Please try again in a few minutes.",
                );
            }
        };
        let request = wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: display_name,
            }
            .encode_to_vec(),
            0,
            false,
        );
        self.handle_message(&client, request, self.now_ms()).await;
        // Extraer la respuesta room_created de la cola del cliente.
        let Some(reply) = client.take_message() else {
            let client_arc = client.clone();
            let server = self.clone();
            server.remove_client(&client_arc).await;
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_full",
                "The party server is busy. Please try again in a few minutes.",
            );
        };
        let reply = match wire::decode_request(reply) {
            Ok(reply) => reply,
            Err(_) => {
                let client_arc = client.clone();
                let server = self.clone();
                server.remove_client(&client_arc).await;
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    "Unexpected room creation reply.",
                );
            }
        };
        if reply.msg_type != MSG_TYPE_ROOM_CREATED {
            let payload = reply
                .decode_payload::<pb::ErrorPayload>()
                .map(|e| e.message)
                .unwrap_or_default();
            let client_arc = client.clone();
            let server = self.clone();
            server.remove_client(&client_arc).await;
            return json_error(StatusCode::SERVICE_UNAVAILABLE, "server_full", &payload);
        }
        // Fijar la extensión BitChord de la sala recién creada: límite de
        // miembros solicitado (2–10) y hostOnlyControl=false por defecto.
        if let Some(room) = client.room() {
            // El creador REST es anfitrión BitChord a todos los efectos
            // (el protocolo no tiene prompt de aprobación): marca su socket
            // para que joins posteriores del mismo protocolo se autoaprueben.
            client.mark_bitchord();
            let mut inner = room.inner.write();
            let created_at_ms = inner.bc.created_at_ms;
            let members_meta = std::mem::take(&mut inner.bc.members_meta);
            inner.bc = BcRoomExt {
                max_members: body
                    .max_members
                    .unwrap_or(BC_MAX_MEMBERS_DEFAULT)
                    .clamp(BC_MAX_MEMBERS_MIN, BC_MAX_MEMBERS_MAX),
                host_only_control: false,
                autoplay_enabled: body.autoplay_enabled.unwrap_or(false),
                last_activity_ms: self.now_ms(),
                members_meta,
                created_at_ms,
                ..BcRoomExt::for_new_room()
            };
            ensure_bc_meta(
                &mut inner,
                &client.id(),
                self.now_ms(),
                Some(&valid.display_name),
                Some(valid.avatar_url.clone()),
                Some(&valid.device_id),
            );
            if let Some(autoplay) = body.autoplay_enabled {
                inner.bc.autoplay_enabled = autoplay;
            }
            drop(inner);
            // La extensión persiste (ronda 21): marcar para el flush.
            self.mark_dirty(&room);
        }
        let created = reply.decode_payload::<pb::RoomCreatedPayload>().unwrap();
        let now = self.now_ms();
        let (party, you) = {
            let room = client.room().expect("client just created the room");
            let inner = room.inner.read();
            let metas = self.bc_metas(&inner);
            (
                party_wire(&inner, &metas, now),
                members_wire(&inner, &metas)
                    .into_iter()
                    .find(|m| m.user_id == created.user_id)
                    .unwrap_or_default(),
            )
        };
        let body = serde_json::json!({
            // El código público de BitChord es el alias de 6: es el que la app
            // persiste (KEY_CODE) y con el que redacta la URL del WS; el
            // canónico de 8 va dentro de `party.fullCode`.
            "code": alias_of(&created.room_code),
            "token": created.session_token,
            "you": you,
            "party": party,
        });
        json_response(StatusCode::CREATED, serde_json::to_vec(&body).unwrap())
    }

    fn bc_metas(&self, inner: &RoomInner) -> HashMap<String, BcMemberMeta> {
        let mut metas = inner.bc.members_meta.clone();
        for user in &inner.state.users {
            metas.entry(user.user_id.clone()).or_insert_with(|| {
                let joined = inner
                    .disconnected
                    .get(&user.user_id)
                    .map(|s| s.disconnect_at.unix_ms())
                    .unwrap_or(inner.state.last_update);
                BcMemberMeta::legacy_for_user(&user.user_id, joined)
            });
        }
        metas
    }

    /// Actualiza la meta real tras un join/rejoin BitChord con éxito:
    /// avatar/nombre/device del body y lastSeen (ronda 24).
    fn bc_touch_meta(&self, room: &crate::server::Room, user_id: &str, valid: &ValidatedJoin) {
        let mut inner = room.inner.write();
        ensure_bc_meta(
            &mut inner,
            user_id,
            self.now_ms(),
            Some(&valid.display_name),
            Some(valid.avatar_url.clone()),
            Some(&valid.device_id),
        );
        if let Some(user) = inner.state.users.iter_mut().find(|u| u.user_id == user_id) {
            user.username = sanitize_string(&valid.display_name, MAX_USERNAME_LENGTH);
        }
        drop(inner);
        self.mark_dirty(room);
    }

    /// Crea un `Client` interno (sin socket) para una operación REST; se
    /// elimina tras la petición si no acaba uniéndose a una sala. El `id`
    /// opcional es el userId del body: preserva el asiento del dispositivo
    /// en reingresos (sin duplicados de identidad).
    fn bc_client_for_rest(
        &self,
        username: &str,
        _avatar: Option<String>,
        id: Option<&str>,
        source: &str,
    ) -> Option<Arc<Client>> {
        if self.registry.read().clients.len() >= MAX_CLIENTS {
            return None;
        }
        let id = id
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| generate_id("user"));
        let client = self.new_client(source.to_owned(), "bitchord-rest");
        client.mark_rest_seat();
        let mut identity = client.identity.write();
        identity.id = id;
        identity.username = username.to_string();
        identity.affiliation_started = true; // REST no negocia capabilities
        drop(identity);
        self.registry
            .write()
            .clients
            .insert(client.connection_id, client.clone());
        Some(client)
    }
}

/// Body create/join validado como el `Validate` del Go (ronda 24):
/// userId/deviceId obligatorios 1–128, displayName trim 1–80 (bytes,
/// rechazo en vez de truncar a 50), avatar vacío = ausente, maxMembers
/// 2–10 también en join. Mensaje específico por campo.
pub(crate) struct ValidatedJoin {
    pub display_name: String,
    pub avatar_url: Option<String>,
    pub user_id: String,
    pub device_id: String,
}

fn validate_join_body(body: &JoinRequestBody) -> Result<ValidatedJoin, &'static str> {
    let user_id = body.user_id.as_deref().unwrap_or_default().trim();
    if user_id.is_empty() || user_id.len() > 128 {
        return Err("userId must be between 1 and 128 characters");
    }
    let device_id = body.device_id.as_deref().unwrap_or_default().trim();
    if device_id.is_empty() || device_id.len() > 128 {
        return Err("deviceId must be between 1 and 128 characters");
    }
    let name = body.display_name.as_deref().unwrap_or_default().trim();
    if name.is_empty() || name.len() > 80 {
        return Err("displayName must be between 1 and 80 characters");
    }
    let display_name = sanitize_string(name, 80);
    if display_name.is_empty() {
        return Err("displayName must be between 1 and 80 characters");
    }
    let avatar = body.avatar_url.as_deref().unwrap_or_default().trim();
    let avatar_url = if avatar.is_empty() {
        None
    } else if avatar.len() > 1000
        || !(avatar.starts_with("http://") || avatar.starts_with("https://"))
    {
        return Err("avatarUrl must be an http(s) URL of at most 1000 characters");
    } else {
        Some(avatar.to_owned())
    };
    if let Some(max_members) = body.max_members
        && !(BC_MAX_MEMBERS_MIN..=BC_MAX_MEMBERS_MAX).contains(&max_members)
    {
        return Err("maxMembers must be between 2 and 10");
    }
    Ok(ValidatedJoin {
        display_name,
        avatar_url,
        user_id: user_id.to_owned(),
        device_id: device_id.to_owned(),
    })
}

// --------------------------- join / leave / snapshot -------------------------

impl Server {
    /// `POST /api/parties/{code}/join` — une un participante. La aprobación
    /// depende del anfitrión: con anfitrión Metrolist la solicitud queda
    /// pendiente para su app (toggle «aprobar automáticamente» o banner) y
    /// la respuesta espera su decisión; BitChord (sala creada por su REST o
    /// anfitrión de su protocolo) no tiene aprobación → autoaprueba, como
    /// el backend Go original.
    pub async fn bc_join_party(
        self: &Arc<Self>,
        request: &mut Request<hyper::body::Incoming>,
        raw_code: &str,
        source: String,
    ) -> Response<Body> {
        // Orden del Go (ronda 24): decode + Validate ANTES de resolver
        // la sala (un body inválido da 422 aunque el código no exista).
        let bytes = match read_body(request).await {
            Ok(bytes) => bytes,
            Err(response) => return response,
        };
        let body = match JoinRequestBody::parse(&bytes) {
            Ok(body) => body,
            Err(message) => {
                return json_error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_json", &message);
            }
        };
        let valid = match validate_join_body(&body) {
            Ok(valid) => valid,
            Err(message) => {
                return json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "validation_error",
                    message,
                );
            }
        };
        let display_name = valid.display_name.clone();
        // Alias de 6 (o canónico de 8) → sala viva por prefijo único.
        // Límite de alias (ronda 21): 3 fallos/fuente/10 min → 429; el
        // rejoin con token válido del asiento está exento.
        let normalized = normalize_code(raw_code);
        let resolved = {
            let registry = self.registry.read();
            resolve_room(&registry, raw_code)
        };
        let (code, room) = match resolved {
            Some(resolved) => {
                if self.alias_join_blocked(&source, &normalized) {
                    let token = bearer_token(request.headers());
                    let token_ok =
                        !token.is_empty()
                            && (self
                                .registry
                                .read()
                                .sessions
                                .get(&token)
                                .is_some_and(|s| s.room_code == resolved.0)
                                || self.registry.read().active_tokens.get(&token).is_some_and(
                                    |c| c.room().is_some_and(|r| r.code == resolved.0),
                                ));
                    if !token_ok {
                        return json_error(
                            StatusCode::TOO_MANY_REQUESTS,
                            "rate_limited",
                            "Too many failed join attempts; try again in a few minutes.",
                        );
                    }
                } else {
                    self.alias_join_succeeded(&source, &normalized);
                }
                resolved
            }
            None => {
                if self.alias_join_blocked(&source, &normalized) {
                    return json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limited",
                        "Too many failed join attempts; try again in a few minutes.",
                    );
                }
                self.alias_join_failed(&source, &normalized);
                return json_error(
                    StatusCode::NOT_FOUND,
                    "no_such_party",
                    "No party with that code.",
                );
            }
        };
        let rejoin_token = bearer_token(request.headers());
        // Rejoin con token válido de sesión desconectada → reconnect del núcleo.
        if !rejoin_token.is_empty() {
            let session = self.registry.read().sessions.get(&rejoin_token).cloned();
            if let Some(session) = session
                && session.room_code == code
            {
                let client = match self.bc_client_for_rest(
                    &display_name,
                    valid.avatar_url.clone(),
                    None,
                    &source,
                ) {
                    Some(client) => client,
                    None => {
                        return json_error(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "server_full",
                            "The party server is busy. Please try again in a few minutes.",
                        );
                    }
                };
                let request = wire::encode_envelope(
                    MSG_TYPE_RECONNECT,
                    pb::ReconnectPayload {
                        session_token: rejoin_token.clone(),
                    }
                    .encode_to_vec(),
                    0,
                    false,
                );
                self.handle_message(&client, request, self.now_ms()).await;
                if client.room().is_some() {
                    self.bc_touch_meta(&room, &session.user_id, &valid);
                    let now = self.now_ms();
                    let (party, you) = {
                        let room = client.room().unwrap();
                        let inner = room.inner.read();
                        let metas = self.bc_metas(&inner);
                        (
                            party_wire(&inner, &metas, now),
                            members_wire(&inner, &metas)
                                .into_iter()
                                .find(|m| m.user_id == session.user_id)
                                .unwrap_or_default(),
                        )
                    };
                    let user_token = {
                        let identity = client.identity.read();
                        identity.token.clone()
                    };
                    let body = serde_json::json!({
                        // Cara pública BitChord: alias de 6 (ver bc_create_party).
                        "code": alias_of(&code),
                        "token": user_token,
                        "you": you,
                        "party": party,
                    });
                    return json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap());
                }
                // Token inválido/expirado: limpia y cae al flujo normal.
                self.remove_client(&client).await;
            }
        }
        // Rejoin con token de asiento VIVO: devuelve el snapshot sin
        // expulsar a nadie (el token es la prueba; el userId no).
        let requested_id = Some(valid.user_id.clone());
        if !rejoin_token.is_empty() {
            let active = self
                .registry
                .read()
                .active_tokens
                .get(&rejoin_token)
                .cloned()
                .filter(|c| c.room().is_some_and(|r| r.code == code));
            if let Some(active) = active {
                // El token es la prueba (ronda 17); el userId del body
                // puede haber cambiado en el dispositivo (Go rejoin por
                // deviceId) y no debe denegar un token válido.
                self.bc_touch_meta(&room, &active.id(), &valid);
                let now = self.now_ms();
                let (party, you) = {
                    let inner = room.inner.read();
                    let metas = self.bc_metas(&inner);
                    (
                        party_wire(&inner, &metas, now),
                        members_wire(&inner, &metas)
                            .into_iter()
                            .find(|m| m.user_id == active.id())
                            .unwrap_or_default(),
                    )
                };
                let body = serde_json::json!({
                    "code": alias_of(&code),
                    "token": rejoin_token,
                    "you": you,
                    "party": party,
                });
                return json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap());
            }
        }
        // Reclamar un asiento EXISTENTE (vivo, desconectado o pendiente)
        // exige el Bearer token de ese asiento, como el backend Go
        // (401 rejoin_denied sin mutar nada). Antes bastaba el userId del
        // body — cosechable en el preview — para suplantar incluso al
        // anfitrión y expulsar su sesión viva (ronda 17). El flujo con
        // token válido ya retornó arriba; si el userId pedido ya tiene
        // asiento y no se probó el token, se deniega.
        if let Some(id) = requested_id.as_deref() {
            let seat_exists = {
                let inner = room.inner.read();
                inner.clients.contains_key(id)
                    || inner.disconnected.contains_key(id)
                    || inner.pending_joins.contains_key(id)
                    || inner.state.users.iter().any(|u| u.user_id == id)
            };
            if seat_exists {
                return json_error(
                    StatusCode::UNAUTHORIZED,
                    "rejoin_denied",
                    "Rejoining an existing seat requires its token.",
                );
            }
        }
        // Meta real desde la solicitud (avatar/nombre/device): si el
        // anfitrión aprueba, joinedAt es el de la solicitud.
        self.bc_touch_meta(&room, &valid.user_id, &valid);
        // Unión nueva: join_room sobre el núcleo; la aprobación depende del
        // anfitrión. BitChord no tiene prompt de aprobación en su protocolo:
        // con anfitrión BitChord el servidor autoaprueba (paridad Go). Con
        // anfitrión **Metrolist** la solicitud queda PENDIENTE para que su
        // app decida con el toggle «aprobar automáticamente» (1.1) o el
        // banner manual — así el prompt aparece de verdad y el «Usuario
        // unido» solo llega tras la aprobación real.
        let client = match self.bc_client_for_rest(
            &display_name,
            valid.avatar_url.clone(),
            requested_id.as_deref(),
            &source,
        ) {
            Some(client) => client,
            None => {
                return json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_full",
                    "The party server is busy. Please try again in a few minutes.",
                );
            }
        };
        // Identidad estable: bc_client_for_rest ya fijó el userId del body.
        let request = wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: code.clone(),
                username: display_name,
            }
            .encode_to_vec(),
            0,
            false,
        );
        self.handle_message(&client, request, self.now_ms()).await;
        // Con anfitrión BitChord/Mochy el núcleo ya autoaprueba dentro del
        // join_room (sin banner en esos protocolos): el cliente llega con
        // asiento asignado y este flujo responde directo.
        if client.room().is_some() {
            let token = {
                let identity = client.identity.read();
                identity.token.clone()
            };
            let now = self.now_ms();
            let (party, you) = {
                let room = client.room().unwrap();
                let inner = room.inner.read();
                let metas = self.bc_metas(&inner);
                (
                    party_wire(&inner, &metas, now),
                    members_wire(&inner, &metas)
                        .into_iter()
                        .find(|m| m.user_id == client.id())
                        .unwrap_or_default(),
                )
            };
            let body = serde_json::json!({
                // Cara pública BitChord: alias de 6 (ver bc_create_party).
                "code": alias_of(&code),
                "token": token,
                "you": you,
                "party": party,
            });
            return json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap());
        }
        let Some(room_ref) = client.pending_room() else {
            let message = client
                .take_message()
                .and_then(|m| wire::decode_request(m).ok())
                .and_then(|m| m.decode_payload::<pb::ErrorPayload>().ok())
                .map(|e| e.message)
                .unwrap_or_else(|| "No party with that code.".into());

            let status = if message == "Room is full" {
                StatusCode::CONFLICT
            } else {
                StatusCode::NOT_FOUND
            };
            let code_out = if status == StatusCode::CONFLICT {
                "party_full"
            } else {
                "no_such_party"
            };
            self.remove_client(&client).await;
            return json_error(status, code_out, &message);
        };
        drop(room_ref);
        // ¿Autoaprueba el servidor? Solo con anfitrión BitChord (sin prompt).
        let host_is_bitchord = {
            let inner = room.inner.read();
            inner.host.as_ref().is_some_and(|h| h.is_bitchord())
        };
        if !host_is_bitchord {
            // Anfitrión Metrolist: el join queda pendiente para su app y la
            // respuesta HTTP espera su decisión (long-poll). El toggle 1.1
            // «aprobar automáticamente» de la app anfitriona emite el
            // APPROVE_JOIN del núcleo apenas llega el join_request; el banner
            // manual emite APPROVE/REJECT al tocar aceptar/rechazar. Aquí se
            // observa el destino de la solicitud hasta 15 s.
            let deadline = tokio::time::Instant::now() + BC_JOIN_DECISION_WAIT;
            loop {
                if client.room().is_some() {
                    // Aprobado por el anfitrión (toggle o banner): sesión viva.
                    let token = {
                        let identity = client.identity.read();
                        identity.token.clone()
                    };
                    let now = self.now_ms();
                    let (party, you) = {
                        let room = client.room().unwrap();
                        let inner = room.inner.read();
                        let metas = self.bc_metas(&inner);
                        (
                            party_wire(&inner, &metas, now),
                            members_wire(&inner, &metas)
                                .into_iter()
                                .find(|m| m.user_id == client.id())
                                .unwrap_or_default(),
                        )
                    };
                    let body = serde_json::json!({
                        // Cara pública BitChord: alias de 6 (ver bc_create_party).
                        "code": alias_of(&code),
                        "token": token,
                        "you": you,
                        "party": party,
                    });
                    return json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap());
                }
                // Rechazo explícito: el núcleo emitió join_rejected al invitado.
                let rejected = client
                    .take_message()
                    .and_then(|m| wire::decode_request(m).ok())
                    .map(|m| m.msg_type == MSG_TYPE_JOIN_REJECTED);
                if let Some(true) = rejected {
                    self.remove_client(&client).await;
                    return json_error(
                        StatusCode::FORBIDDEN,
                        "join_rejected",
                        "The host rejected the join request.",
                    );
                }
                // Desconexión de la sala (p. ej. sala cerrada) o timeout.
                if client.is_closed() || tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(BC_JOIN_DECISION_POLL).await;
            }
            // Timeout sin decisión del anfitrión: la solicitud sigue
            // pendiente (el banner puede aprobarla más tarde); el cliente
            // BitChord reintenta con su token de sesión al reconectar WS.
            let pending_alive = {
                let inner = room.inner.read();
                inner.pending_joins.contains_key(&client.id())
            };
            if pending_alive {
                let token = {
                    let identity = client.identity.read();
                    identity.token.clone()
                };
                let now = self.now_ms();
                let party = {
                    let inner = room.inner.read();
                    party_wire(&inner, &self.bc_metas(&inner), now)
                };
                let body = serde_json::json!({
                    // Cara pública BitChord: alias de 6 (ver bc_create_party).
                    "code": alias_of(&code),
                    "token": token,
                    "party": party,
                    "pending": true,
                });
                json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
            } else {
                // La solicitud desapareció (sala cerrada/limpieza): no colgar.
                self.remove_client(&client).await;
                json_error(
                    StatusCode::NOT_FOUND,
                    "no_such_party",
                    "No party with that code.",
                )
            }
        } else {
            // La aprobación automática no debe tomar `sync_gate` aquí: el núcleo
            // `join_room` ya tomó el gate al procesar la petición, y `handle_message`
            // (APPROVE_JOIN) lo vuelve a tomar — un tercer lock en este punto
            // interbloquearía la petición REST.
            let approved = {
                // Aprobar automáticamente el join pendiente desde el lado host.
                let inner = room.inner.read();
                inner.pending_joins.get(&client.id()).map(|c| c.id())
            };
            let Some(user_id) = approved else {
                self.remove_client(&client).await;
                return json_error(
                    StatusCode::NOT_FOUND,
                    "no_such_party",
                    "No party with that code.",
                );
            };
            let request = wire::encode_envelope(
                MSG_TYPE_APPROVE_JOIN,
                pb::ApproveJoinPayload { user_id }.encode_to_vec(),
                0,
                false,
            );
            let host_client = {
                let inner = room.inner.read();
                inner.host.clone()
            };
            let Some(host_client) = host_client else {
                self.remove_client(&client).await;
                return json_error(
                    StatusCode::NOT_FOUND,
                    "no_such_party",
                    "No party with that code.",
                );
            };
            self.handle_message(&host_client, request, self.now_ms())
                .await;
            // El cliente debe estar ahora en la sala con su token.
            if client.room().is_none() {
                self.remove_client(&client).await;
                return json_error(
                    StatusCode::NOT_FOUND,
                    "no_such_party",
                    "No party with that code.",
                );
            }
            let token = {
                let identity = client.identity.read();
                identity.token.clone()
            };
            let now = self.now_ms();
            let (party, you) = {
                let room = client.room().unwrap();
                let inner = room.inner.read();
                let metas = self.bc_metas(&inner);
                (
                    party_wire(&inner, &metas, now),
                    members_wire(&inner, &metas)
                        .into_iter()
                        .find(|m| m.user_id == client.id())
                        .unwrap_or_default(),
                )
            };
            let body = serde_json::json!({
                // Cara pública BitChord: alias de 6 (ver bc_create_party).
                "code": alias_of(&code),
                "token": token,
                "you": you,
                "party": party,
            });
            json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
        }
    }

    /// `POST /api/parties/{code}/leave` — desconexión limpia vía token.
    pub async fn bc_leave_party(
        self: &Arc<Self>,
        request: &http::HeaderMap,
        raw_code: &str,
    ) -> Response<Body> {
        let code = {
            // Alias de 6 (o canónico de 8) → sala viva por prefijo único.
            let registry = self.registry.read();
            match resolve_room(&registry, raw_code) {
                Some((code, _)) => code,
                None => {
                    return json_error(
                        StatusCode::NOT_FOUND,
                        "no_such_party",
                        "No party with that code.",
                    );
                }
            }
        };
        let token = bearer_token(request);
        if token.is_empty() {
            return json_error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Missing bearer token.",
            );
        }
        let Some(client) = self.registry.read().active_tokens.get(&token).cloned() else {
            return json_error(
                StatusCode::UNAUTHORIZED,
                "bad_token",
                "This device is not a member of that party.",
            );
        };
        let in_room = client.room().is_some_and(|r| r.code == code);
        if !in_room {
            return json_error(
                StatusCode::UNAUTHORIZED,
                "bad_token",
                "This device is not a member of that party.",
            );
        }
        let request = wire::encode_envelope(
            MSG_TYPE_LEAVE_ROOM,
            pb::LeaveRoomPayload {}.encode_to_vec(),
            0,
            false,
        );
        self.handle_message(&client, request, self.now_ms()).await;
        let body = serde_json::json!({ "ok": true });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// `GET /api/parties/{code}/preview` — vista pública de la sala (sin auth).
    /// Expone el **código completo de 8** en `fullCode` para que un usuario
    /// de Metrolist pueda unirse a una sala creada desde BitChord (BitChord
    /// parsea con `ignoreUnknownKeys` y no se ve afectado).
    pub fn bc_preview_party(&self, raw_code: &str, source: &str) -> Response<Body> {
        let normalized = normalize_code(raw_code);
        let resolved = {
            let registry = self.registry.read();
            resolve_room(&registry, raw_code)
        };
        let (code, room) = match resolved {
            Some(resolved) => {
                if self.alias_join_blocked(source, &normalized) {
                    return json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limited",
                        "Too many failed join attempts; try again in a few minutes.",
                    );
                }
                self.alias_join_succeeded(source, &normalized);
                resolved
            }
            None => {
                if self.alias_join_blocked(source, &normalized) {
                    return json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limited",
                        "Too many failed join attempts; try again in a few minutes.",
                    );
                }
                self.alias_join_failed(source, &normalized);
                return json_error(
                    StatusCode::NOT_FOUND,
                    "no_such_party",
                    "No party with that code.",
                );
            }
        };
        let _now = self.now_ms();
        let inner = room.inner.read();
        let metas = self.bc_metas(&inner);
        let full_members = members_wire(&inner, &metas);
        // Preview sin auth: solo displayName/avatarUrl/isHost, como el Go.
        // Exponer userId/memberId permitía cosechar el id del anfitrión y
        // reclamar su asiento (ronda 17).
        let members: Vec<serde_json::Value> = full_members
            .iter()
            .map(|m| {
                serde_json::json!({
                    "displayName": m.display_name,
                    "avatarUrl": m.avatar_url,
                    "isHost": m.is_host,
                })
            })
            .collect();
        let member_count = members.len();
        let body = serde_json::json!({
            "code": alias_of(&code),
            "fullCode": code,
            "hostName": inner
                .state
                .users
                .iter()
                .find(|u| u.is_host)
                .map(|u| u.username.clone())
                .unwrap_or_default(),
            "memberCount": member_count,
            "maxMembers": effective_max_members(&inner),
            "isFull": member_count >= effective_max_members(&inner) as usize,
            "members": members,
        });
        json_response(StatusCode::OK, serde_json::to_vec(&body).unwrap())
    }

    /// `GET /api/parties/{code}` (con token) y `GET /api/parties/{code}/preview`
    /// (sin token): envoltorio REST del snapshot de sala.
    pub fn bc_party_snapshot_rest(
        &self,
        request: &http::HeaderMap,
        rest: &str,
        source: &str,
    ) -> Response<Body> {
        if let Some(code) = rest.strip_suffix("/preview") {
            return self.bc_preview_party(code, source);
        }
        // Alias de 6 (o canónico de 8) → sala viva por prefijo único.
        let (code, room) = {
            let registry = self.registry.read();
            match resolve_room(&registry, rest) {
                Some(resolved) => resolved,
                None => {
                    return json_error(
                        StatusCode::NOT_FOUND,
                        "no_such_party",
                        "No party with that code.",
                    );
                }
            }
        };
        let token = bearer_token(request);
        if token.is_empty() {
            return json_error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Missing bearer token.",
            );
        }
        let Some(client) = self.registry.read().active_tokens.get(&token).cloned() else {
            return json_error(
                StatusCode::UNAUTHORIZED,
                "bad_token",
                "This device is not a member of that party.",
            );
        };
        if !client.room().is_some_and(|r| r.code == code) {
            return json_error(
                StatusCode::UNAUTHORIZED,
                "bad_token",
                "This device is not a member of that party.",
            );
        }
        let now = self.now_ms();
        let inner = room.inner.read();
        let metas = self.bc_metas(&inner);
        let party = party_wire(&inner, &metas, now);
        json_response(StatusCode::OK, serde_json::to_vec(&party).unwrap())
    }
}

// ------------------------------ WS JSON loop ---------------------------------

/// Reconexión de un socket BitChord con token de sesión desconectada: el
/// cliente reintenta el WS con el token viejo (su única salida de
/// "Reconectando…" es un frame JSON `error`/`bye`, así que un 401 HTTP
/// pre-upgrade lo dejaría girando para siempre). Se fabrica el cliente REST,
/// se completa el `reconnect` del núcleo — que restaura `user_id`, rol de
/// host y estado — y se entra al bucle JSON normal con su `welcome`.
pub(crate) async fn bc_reconnect_socket(
    server: Arc<Server>,
    session: Session,
    token: String,
    mut stream: tokio::net::TcpStream,
    initial: Bytes,
) {
    // La sesión solo es reclamable una vez; si otra reconexión ganó la
    // carrera, el núcleo rechazará y este socket se cierra limpio.
    let Some(client) = server.bc_client_for_rest(&session.username, None, None, "") else {
        let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
        return;
    };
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
        .handle_message(&client, request, server.now_ms())
        .await;
    if client.room().is_none() {
        // Sesión expirada o revocada: frame `error` + close para que el
        // cliente abandone el bucle (única señal que entiende) y limpieza.
        client.mark_bitchord();
        let error = serde_json::json!({
            "type": "error",
            "error": "bad_token",
            "message": "This device is no longer a member of that party.",
        });
        if let Ok(payload) = serde_json::to_vec(&error) {
            let _ = crate::websocket::write_text_frame(&mut stream, &payload).await;
        }
        let _ = tokio::time::timeout(
            WRITE_TIMEOUT,
            tokio::io::AsyncWriteExt::shutdown(&mut stream),
        )
        .await;
        server.remove_client(&client).await;
        return;
    }
    client.mark_bitchord();
    run_bitchord_socket(server, client, stream, initial).await;
}

/// Bucle del WebSocket BitChord. Reutiliza el lector de frames del WS de
/// Metrolist (`websocket::run` no sirve porque es binario+protobuf): se
/// implementa un bucle dedicado sobre el mismo `TcpStream` y el lector de
/// frames de `crate::websocket`, enviando tramas **texto** JSON.
pub(crate) async fn run_bitchord_socket(
    server: Arc<Server>,
    client: Arc<Client>,
    mut stream: tokio::net::TcpStream,
    initial: Bytes,
) {
    use crate::websocket::{parse_header, unmask};
    use bytes::Buf;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // Purga de mensajes encolados durante la fase REST (sin framing WS):
    // son avisos del núcleo previos a la apertura del socket (p. ej.
    // join_approved), no frames entregables. El estado se pide con `sync`.
    while client.take_message().is_some() {}
    client.framed.store(true, Ordering::Relaxed);
    // Frame de bienvenida: mismo saludo que el backend Go al abrir el WS.
    if let Some(room) = client.room() {
        let now = server.now_ms();
        let (welcome, _) = {
            let inner = room.inner.read();
            let metas = server.bc_metas(&inner);
            let user_id = client.id();
            let you = members_wire(&inner, &metas)
                .into_iter()
                .find(|m| m.user_id == user_id)
                .unwrap_or_default();
            (
                WelcomeFrame {
                    kind: "welcome",
                    you,
                    party: party_wire(&inner, &metas, now),
                    server_ms: now,
                },
                metas,
            )
        };
        enqueue_json(&client, &welcome);
    }
    // Bienvenida diferida: un solicitante pendiente (aún sin asiento) la
    // recibe cuando el anfitrión lo aprueba. `join_approved` del núcleo ya
    // está encolado (fase REST sin framing): se purga arriba y aquí se
    // observa el asiento hasta 15 s, hora en la que el banner decide.
    let deferred_welcome = client.room().is_none();
    let welcome_deadline = tokio::time::Instant::now() + BC_JOIN_DECISION_WAIT;
    while deferred_welcome && tokio::time::Instant::now() < welcome_deadline {
        if client.aborted.load(Ordering::Acquire) || client.is_closed() {
            break;
        }
        if let Some(room) = client.room() {
            let now = server.now_ms();
            let welcome = {
                let inner = room.inner.read();
                let metas = server.bc_metas(&inner);
                let user_id = client.id();
                let you = members_wire(&inner, &metas)
                    .into_iter()
                    .find(|m| m.user_id == user_id)
                    .unwrap_or_default();
                WelcomeFrame {
                    kind: "welcome",
                    you,
                    party: party_wire(&inner, &metas, now),
                    server_ms: now,
                }
            };
            enqueue_json(&client, &welcome);
            break;
        }
        if client
            .take_message()
            .and_then(|m| wire::decode_request(m).ok())
            .is_some_and(|m| m.msg_type == MSG_TYPE_JOIN_REJECTED)
        {
            // Rechazado: frame `bye` + cierre, la señal que la app BitChord
            // entiende para salir del estado «uniéndose».
            let bye = serde_json::json!({
                "type": "bye",
                "reason": "join_rejected",
            });
            if let Ok(payload) = serde_json::to_vec(&bye) {
                let _ = crate::websocket::write_text_frame(&mut stream, &payload).await;
            }
            client.close(1008, "join_rejected");
            server.remove_client(&client).await;
            return;
        }
        tokio::time::sleep(BC_JOIN_DECISION_POLL).await;
    }
    let mut input = bytes::BytesMut::with_capacity(512);
    input.extend_from_slice(&initial);
    let mut fragments = Vec::new();
    let mut fragmented = false;
    let mut deadline =
        tokio::time::Instant::now() + tokio::time::Duration::from_millis(BC_IDLE_TIMEOUT_MS);
    let timer = tokio::time::sleep_until(crate::websocket::idle_timer_deadline(deadline));
    tokio::pin!(timer);
    // Ping WS del servidor cada 30 s para medir RTT (ronda 26): sin
    // esto rtt_ms era 0 y deputy/compensación trataban a BitChord
    // como desconocido.
    let mut next_ping = tokio::time::Instant::now() + PING_INTERVAL;
    let mut frame_rate =
        crate::client::SlidingRateLimiter::new(BC_FRAME_RATE_LIMIT, Duration::from_secs(1));
    let mut control_rate =
        crate::client::SlidingRateLimiter::new(BC_CONTROL_RATE_LIMIT, Duration::from_secs(1));
    'socket: loop {
        if client.aborted.load(Ordering::Acquire) {
            break;
        }
        if tokio::time::Instant::now() >= next_ping {
            next_ping = tokio::time::Instant::now() + PING_INTERVAL;
            client
                .last_ping_sent
                .store(server.now_ms(), Ordering::Relaxed);
            if crate::websocket::write_bytes(&stream, &[0x89, 0])
                .await
                .is_err()
            {
                break;
            }
        }
        // Despachar la cola de salida con UN deadline para todo el lote
        // (ronda 21): pop_outbound descuenta bytes y un cliente lento
        // aborta el socket en WRITE_TIMEOUT, no en 256 × WRITE_TIMEOUT.
        let drain_deadline = tokio::time::Instant::now() + WRITE_TIMEOUT;
        loop {
            let Some(frame) = client.pop_outbound() else {
                break;
            };
            if !matches!(frame.first(), Some(0x81)) {
                continue;
            }
            if crate::websocket::write_bytes_deadline(&stream, &frame, drain_deadline)
                .await
                .is_err()
            {
                break 'socket;
            }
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
                            + tokio::time::Duration::from_millis(BC_IDLE_TIMEOUT_MS);
                        let data = if h.opcode == 0 {
                            fragments.as_slice()
                        } else {
                            payload
                        };
                        // Cap de frame BC (ronda 25): 128 KiB por defecto
                        // (JAM_WEBSOCKET_MAX_BYTES), no los 16 KiB del Go
                        // que desconectan setQueue legítimos con historial
                        // largo ni los 512 KiB compartidos de antes.
                        if data.len() > server.config.bc_ws_max_bytes {
                            bc_error(&client, "frame_too_large", "Frame is too large.");
                            client.close(1009, "frame_too_large");
                            fragments.clear();
                            continue 'socket;
                        }
                        // Rate-limit Go: 30 frames/s, 25 controles/s.
                        let now = std::time::Instant::now();
                        let kind = serde_json::from_slice::<serde_json::Value>(data)
                            .ok()
                            .and_then(|v| v["type"].as_str().map(str::to_owned))
                            .unwrap_or_default();
                        let decision = frame_rate.accept(now);
                        let decision = if decision == crate::client::RateDecision::Allowed
                            && kind == "control"
                        {
                            control_rate.accept(now)
                        } else {
                            decision
                        };
                        match decision {
                            crate::client::RateDecision::Allowed => {
                                dispatch_json(&server, &client, data, received_at).await;
                            }
                            crate::client::RateDecision::RejectedNotify => {
                                bc_error(&client, "rate_limited", "Too many messages.");
                            }
                            crate::client::RateDecision::Rejected => {}
                        }
                        fragments.clear();
                    }
                }
                8 => {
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
                    // Pong del protocolo WS.
                    let mut pong = vec![0x8A, payload.len() as u8];
                    pong.extend_from_slice(payload);
                    let _ = crate::websocket::write_bytes(&stream, &pong).await;
                    deadline = tokio::time::Instant::now()
                        + tokio::time::Duration::from_millis(BC_IDLE_TIMEOUT_MS);
                }
                10 => {
                    let sent = client.last_ping_sent.load(Ordering::Relaxed);
                    if sent > 0 {
                        client
                            .rtt_ms
                            .store(received_at.saturating_sub(sent).max(1), Ordering::Relaxed);
                    }
                    deadline = tokio::time::Instant::now()
                        + tokio::time::Duration::from_millis(BC_IDLE_TIMEOUT_MS);
                }
                _ => unreachable!(),
            }
            input.advance(h.size + h.len);
            continue;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let wake = deadline.min(next_ping);
        if timer.deadline() <= now || timer.deadline() > wake {
            timer
                .as_mut()
                .reset(crate::websocket::idle_timer_deadline(wake));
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

/// `bye` BitChord para cierres que nacen en otro protocolo (end de
/// Mochy, cierre de sala del núcleo, ronda 20).
pub(crate) fn bc_enqueue_bye(client: &Client, reason: &str, message: &str) -> bool {
    enqueue_json(
        client,
        &serde_json::json!({
            "type": "bye",
            "reason": reason,
            "message": message,
        }),
    )
}

/// Encola un frame JSON como trama texto del WS (opcode 0x81).
fn enqueue_json(client: &Client, frame: &impl serde::Serialize) -> bool {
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
    // Trama ya construida (opcode texto): se encola sin re-framing, como hace
    // `enqueue_frame` del WS Metrolist. Antes del handshake (`framed=false`,
    // fase REST) se descarta — el estado se pide con `sync` al conectar.
    if !client.framed.load(Ordering::Relaxed) {
        return true;
    }
    let kind = serde_json::from_slice::<serde_json::Value>(&json)
        .ok()
        .and_then(|v| v["type"].as_str().map(str::to_owned))
        .unwrap_or_default();
    client.enqueue_json_frame(out.freeze(), json.len(), &kind)
}

/// Procesa un frame JSON entrante de BitChord.
async fn dispatch_json(server: &Arc<Server>, client: &Arc<Client>, data: &[u8], received_at: i64) {
    // lastSeen real (ronda 24): cada frame que pasa el presupuesto.
    if let Some(room) = client.room() {
        let mut inner = room.inner.write();
        if let Some(meta) = inner.bc.members_meta.get_mut(&client.id()) {
            meta.last_seen_ms = received_at;
        }
    }
    let Some(frame) = bitchord::incoming_frame(data) else {
        // JSON malformado/no-objeto: error visible y socket vivo
        // (desviación deliberada del Go, que desconecta; `null` se
        // ignora en silencio como allí). Tipo desconocido también se
        // ignora abajo, como el Go.
        if data.trim_ascii() != b"null" {
            bc_error(client, "bad_frame", "Malformed JSON frame.");
        }
        return;
    };
    match frame.kind.as_str() {
        "ping" => {
            let pong = PongFrame {
                kind: "pong",
                client_ms: frame.client_ms,
                server_ms: server.now_ms(),
            };
            enqueue_json(client, &pong);
        }
        "sync" => {
            let Some(room) = client.room() else { return };
            let now = server.now_ms();
            let inner = room.inner.read();
            if inner.active(client) {
                let state = StateFrame {
                    kind: "state",
                    playback: playback_wire(&inner, now),
                    server_ms: now,
                };
                enqueue_json(client, &state);
            }
        }
        "syncQueue" => {
            let Some(room) = client.room() else { return };
            let now = server.now_ms();
            let inner = room.inner.read();
            if inner.active(client) {
                let queue = QueueFrame {
                    kind: "queue",
                    queue: queue_wire(&inner),
                    server_ms: now,
                };
                enqueue_json(client, &queue);
            }
        }
        "report" => {
            // Log-only: sin efecto en el estado (paridad con el backend Go).
        }
        "control" => {
            handle_control(server, client, frame, received_at).await;
        }
        _ => {}
    }
}

fn bc_error(client: &Client, code: &str, message: &str) {
    enqueue_json(
        client,
        &ErrorFrame {
            kind: "error",
            error: code.into(),
            message: message.into(),
        },
    );
}

/// Aviso de sugerencia resuelta traducido al autor BitChord (ronda 19):
/// BitChord no tiene sugerencias nativas, así que el aviso del núcleo
/// (Protobuf) se perdía. Aprobada → frame `activity` visible en su feed
/// (la cola actualizada viaja aparte en `queue`); rechazada → frame
/// `error` con código `suggestion_rejected`, visible en su UI.
pub(crate) fn bc_send_suggestion_notice(
    client: &Client,
    approved: bool,
    suggestion_id: &str,
    track_title: &str,
    reason: &str,
    now_ms: i64,
) -> bool {
    if approved {
        let detail = if track_title.is_empty() {
            "Suggestion approved and queued".to_owned()
        } else {
            format!("Suggestion approved and queued: {track_title}")
        };
        enqueue_json(
            client,
            &ActivityFrame {
                kind: "activity",
                action: "suggestionApproved".into(),
                by: client.username(),
                detail,
                at_ms: now_ms,
            },
        )
    } else {
        let message = if reason.is_empty() {
            format!("Suggestion rejected ({suggestion_id}).")
        } else {
            reason.to_owned()
        };
        enqueue_json(
            client,
            &ErrorFrame {
                kind: "error",
                error: "suggestion_rejected".into(),
                message,
            },
        )
    }
}

/// Matriz de democracia para un emisor BitChord (ronda 19): (es
/// anfitrión, host-only activo, cara del anfitrión). En democracia el
/// invitado controla directo con cualquier anfitrión; con
/// `hostOnlyControl` solo sugiere (setTrack/queueAdd/next) si el
/// anfitrión es Metrolist —su banner decide— y en el resto rebota con
/// `host_only`, como el Go.
fn bc_control_matrix(client: &Arc<Client>) -> (bool, bool, HostFace) {
    let Some(room) = client.room() else {
        return (false, false, HostFace::None);
    };
    let inner = room.inner.read();
    (
        inner.is_host(client),
        inner.host_only_control(),
        inner.host_face(),
    )
}

/// ¿Eco de fin de canción para un invitado BitChord con anfitrión
/// Metrolist? (ronda 16: pista ya reproducida en la sala = estado, no
/// intención; en democracia tampoco debe re-sonar por la vía directa).
fn bc_is_echo(client: &Arc<Client>, track_id: &str) -> bool {
    let Some(room) = client.room() else {
        return false;
    };
    let inner = room.inner.read();
    !inner.is_host(client)
        && inner.host_face() == HostFace::Metrolist
        && has_played(&inner, track_id)
}

/// Posición viva de la sala (para play/pause sin `positionMs`: el Go usa
/// la posición actual, no 0).
fn bc_live_position(server: &Server, client: &Client) -> i64 {
    let Some(room) = client.room() else { return 0 };
    let inner = room.inner.read();
    inner.state.live_snapshot(server.now_ms()).position.max(0)
}

/// Snapshot (actual, upcoming, título) para traducir operaciones de cola
/// BitChord — que hablan de la cola comunicada [actual, …upcoming] — a un
/// `sync_queue` del núcleo con la upcoming resultante.
type BcQueueSnapshot = (
    Option<std::sync::Arc<TrackRecord>>,
    Vec<std::sync::Arc<TrackRecord>>,
    String,
);

fn bc_queue_snapshot(client: &Client) -> Option<BcQueueSnapshot> {
    let room = client.room()?;
    let inner = room.inner.read();
    Some((
        inner.state.current_track().cloned(),
        inner.state.queue().tracks().to_vec(),
        inner.state.queue_title.clone(),
    ))
}

/// Payload `sync_queue` con la upcoming dada + niveles `fromAutoplay`
/// alineados (el protobuf no los transporta; ver
/// `playback_action_with_autoplay`).
fn bc_sync_queue_payload(
    upcoming: &[std::sync::Arc<TrackRecord>],
    queue_title: &str,
) -> (pb::PlaybackActionPayload, Vec<bool>) {
    let payload = pb::PlaybackActionPayload {
        action: ACTION_SYNC_QUEUE.into(),
        queue: upcoming
            .iter()
            .map(|t| pb::TrackInfo::from(&t.to_info()))
            .collect(),
        queue_title: queue_title.to_owned(),
        ..Default::default()
    };
    let flags = upcoming.iter().map(|t| t.from_autoplay()).collect();
    (payload, flags)
}

/// Copia de `video_id` más cercana a `around` en una cola con historial
/// (`nearestIndexOf` del Go): la siguiente primero, luego la anterior, y
/// detrás del cursor cuesta un poco más que delante.
fn bc_nearest_index(
    queue: &[bitchord::IncomingTrack],
    video_id: &str,
    around: i64,
) -> Option<usize> {
    let at = |i: i64| -> Option<usize> {
        usize::try_from(i)
            .ok()
            .filter(|&i| i < queue.len() && queue[i].video_id == video_id)
    };
    if let Some(i) = at(around + 1) {
        return Some(i);
    }
    if let Some(i) = at(around - 1) {
        return Some(i);
    }
    let mut best: Option<(usize, i64)> = None;
    for (i, track) in queue.iter().enumerate() {
        if track.video_id != video_id {
            continue;
        }
        let distance = i as i64 - around;
        let distance = if distance < 0 {
            -distance * 2 + 1
        } else {
            distance
        };
        if best.is_none_or(|(_, d)| distance < d) {
            best = Some((i, distance));
        }
    }
    best.map(|(i, _)| i)
}

/// Traduce una acción `control` de BitChord a un `playback_action` Protobuf
/// del núcleo y lo difunde; el broadcast del núcleo llega a TODOS los
/// sockets (Metrolist Protobuf y BitChord JSON) mediante el gancho de
/// traducción del adaptador.
async fn handle_control(
    server: &Arc<Server>,
    client: &Arc<Client>,
    frame: IncomingFrame,
    received_at: i64,
) {
    let Some(action) = frame.action.clone() else {
        bc_error(client, "unknown_action", "Unknown control action ''");
        return;
    };
    // Matriz de democracia (ronda 19) antes que nada para reproducción,
    // cola y autoplay: en democracia el invitado aplica directo; con
    // `hostOnlyControl` sugiere solo si el anfitrión es Metrolist
    // (setTrack/queueAdd/next → banner) y en el resto recibe
    // `host_only` sin sugerir ni aplicar (ronda 18). Los controles
    // nativos de anfitrión (setMaxMembers/setHostOnlyControl/kick)
    // tienen su propio chequeo: moderación siempre solo-anfitrión.
    let (bc_is_host, bc_host_only, bc_face) = bc_control_matrix(client);
    if !bc_is_host
        && bc_host_only
        && matches!(
            action.as_str(),
            "play"
                | "pause"
                | "seek"
                | "setTrack"
                | "setQueue"
                | "queueAdd"
                | "queueRemove"
                | "queueClear"
                | "queueMove"
                | "next"
                | "previous"
                | "setAutoplay"
        )
        && !(bc_face == HostFace::Metrolist
            && matches!(action.as_str(), "setTrack" | "queueAdd" | "next"))
    {
        bc_error(
            client,
            "host_only",
            "Only the host can control the music in this party.",
        );
        return;
    }
    let mut payload = pb::PlaybackActionPayload {
        ..Default::default()
    };
    // Niveles fromAutoplay que acompañan al payload (ver helpers arriba).
    let mut autoplay_hint: Option<Vec<bool>> = None;
    match action.as_str() {
        "play" => {
            payload.action = ACTION_PLAY.into();
            // Sin positionMs el Go arranca en la posición actual.
            payload.position = frame
                .position_ms
                .map(|p| p.max(0))
                .unwrap_or_else(|| bc_live_position(server, client));
        }
        "pause" => {
            payload.action = ACTION_PAUSE.into();
            payload.position = frame
                .position_ms
                .map(|p| p.max(0))
                .unwrap_or_else(|| bc_live_position(server, client));
        }
        "seek" => {
            let Some(position) = frame.position_ms else {
                bc_error(client, "missing_position", "Seek requires positionMs.");
                return;
            };
            payload.action = ACTION_SEEK.into();
            payload.position = position.max(0);
        }
        "setTrack" => {
            let Some(track) = frame.track.clone().filter(|t| !t.video_id.is_empty()) else {
                bc_error(client, "invalid_track", "Track must include videoId.");
                return;
            };
            // Host-only con anfitrión Metrolist: el invitado BitChord pide
            // la pista como sugerencia (ver `suggest_to_metro_host`); en
            // democracia cambia la pista directo, como el Go.
            if suggest_to_metro_host(server, client, std::slice::from_ref(&track)).await {
                send_control_activity(server, client, "setTrack").await;
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            // Democracia con anfitrión Metrolist: control directo, pero el
            // eco de fin de canción (pista ya reproducida) no re-suena —
            // éxito sin mutación, como en la ruta de sugerencia (ronda 16).
            if bc_is_echo(client, &track.video_id) {
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            payload.action = ACTION_CHANGE_TRACK.into();
            payload.track_info = Some(pb::TrackInfo::from(&incoming_track_info(&track)));
            payload.position = frame.position_ms.unwrap_or(0).max(0);
            autoplay_hint = Some(vec![track.from_autoplay]);
            // Ronda 18: setTrack NO toca la cola. El cliente real manda la
            // cola antes en un `setQueue` previo solo si difiere
            // (PartySync.publish) y el `setTrack` lleva solo
            // track+positionMs+isPlaying; antes esto ponía
            // `replace_queue` con el `queue` del frame (vacío en campo) y
            // borraba la upcoming en cada cambio de pista. Un `queue`
            // heredado en el frame se ignora, como en el Go.
        }
        "setQueue" => {
            // El cliente publica historial+actual+upcoming con
            // `queueIndex` en su pista local (PartySync.publish, antes del
            // setTrack si la pista cambió). Al núcleo solo va la upcoming:
            // lo posterior al ancla. Ancla, como el Go: el índice del
            // emisor si nombra la pista actual del núcleo; si no, la copia
            // de la actual más cercana a ese índice. Si la actual no está
            // en la lista (salto a otra cola: el setTrack viene detrás),
            // el índice del emisor manda y la upcoming es lo posterior a
            // su pista. Sin índice válido ni actual en la lista, toda la
            // lista es upcoming. Cola vacía = upcoming vacía, aceptada
            // (antes rebotaba con missing_track).
            let queue = frame.queue.clone().unwrap_or_default();
            let (current, _upcoming, queue_title) =
                bc_queue_snapshot(client).unwrap_or((None, Vec::new(), String::new()));
            let sent_index = frame.queue_index.unwrap_or(-1);
            let anchor: Option<usize> = match &current {
                Some(current) => {
                    let sent_names_current = usize::try_from(sent_index)
                        .ok()
                        .and_then(|i| queue.get(i))
                        .is_some_and(|t| t.video_id == current.id());
                    if sent_names_current {
                        usize::try_from(sent_index).ok()
                    } else {
                        bc_nearest_index(&queue, current.id(), sent_index).or_else(|| {
                            usize::try_from(sent_index)
                                .ok()
                                .filter(|&i| i < queue.len())
                        })
                    }
                }
                None => usize::try_from(sent_index)
                    .ok()
                    .filter(|&i| i < queue.len()),
            };
            let upcoming: Vec<_> = match anchor {
                Some(anchor) => queue[anchor + 1..].to_vec(),
                None => queue.clone(),
            }
            .into_iter()
            .take(BC_MAX_UPCOMING_QUEUE)
            .collect();
            payload.action = ACTION_SYNC_QUEUE.into();
            payload.queue = upcoming
                .iter()
                .map(|t| pb::TrackInfo::from(&incoming_track_info(t)))
                .collect();
            payload.queue_title = queue_title;
            autoplay_hint = Some(upcoming.iter().map(|t| t.from_autoplay).collect());
        }
        "queueAdd" => {
            let mut tracks = match (frame.tracks.clone(), frame.track.clone()) {
                (Some(tracks), _) if !tracks.is_empty() => tracks,
                (None, Some(track)) => vec![track],
                _ => {
                    bc_error(client, "no_tracks", "No tracks to add.");
                    return;
                }
            };
            // Colaboración cross-protocol: si el anfitrión es Metrolist, un
            // invitado BitChord no debe meter su pista directamente en la
            // cola — la app Metrolist del anfitrión tiene el ajuste
            // «Aprobar y poner en cola automáticamente sugerencias de
            // canciones de los invitados», y el backend Go de BitChord no
            // tiene sugerencias (todo entra directo). Cuando el anfitrión
            // es Metrolist, la adición se entrega como sugerencia
            // (SUGGESTION_RECEIVED al host): el toggle del anfitrión la
            // aprueba sola si está activo, o espera su decisión si no. Con
            // anfitrión BitChord se mantiene el comportamiento Go (entrada
            // directa a la cola).
            if suggest_to_metro_host(server, client, &tracks).await {
                send_control_activity(server, client, "queueAdd").await;
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            // Democracia con anfitrión Metrolist: entran directo salvo los
            // ecos de fin de canción del lote (ronda 16).
            tracks.retain(|track| !bc_is_echo(client, &track.video_id));
            if tracks.is_empty() {
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            // AddUpcoming del Go sobre la upcoming del núcleo, en un solo
            // sync_queue (antes: una acción por pista, con los extras
            // aplicados ANTES que la primera — el lote quedaba invertido —
            // y `insert_next` en cascada invertía también el playNext):
            // - tope de 25 upcoming; sin hueco, `queue_full` visible;
            // - duplicados manuales permitidos, incluso de la actual;
            // - duplicados fromAutoplay filtrados (ya esperando o
            //   repetidos en el lote: dos proveedores de AutoPlay a la vez
            //   no duplican la estación); si todo el lote era eso, éxito
            //   sin mutación, como el Go;
            // - playNext inserta el lote al frente EN ORDEN; si no, al
            //   final en orden. El lote se trunca a los huecos libres.
            let (_current, upcoming, queue_title) =
                bc_queue_snapshot(client).unwrap_or((None, Vec::new(), String::new()));
            let slots = BC_MAX_UPCOMING_QUEUE.saturating_sub(upcoming.len());
            if slots == 0 {
                bc_error(client, "queue_full", "The upcoming queue is full.");
                return;
            }
            let mut waiting: std::collections::HashSet<&str> =
                upcoming.iter().map(|t| t.id()).collect();
            let mut to_add: Vec<bitchord::IncomingTrack> = Vec::new();
            for track in &tracks {
                if track.from_autoplay {
                    if waiting.contains(track.video_id.as_str()) {
                        continue;
                    }
                    waiting.insert(track.video_id.as_str());
                }
                to_add.push(track.clone());
            }
            if to_add.is_empty() {
                send_control_activity(server, client, "queueAdd").await;
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            to_add.truncate(slots);
            let added: Vec<std::sync::Arc<TrackRecord>> = to_add
                .iter()
                .filter_map(|t| t.clone().into_core())
                .collect();
            if added.is_empty() {
                bc_error(client, "invalid_track", "Track must include videoId.");
                return;
            }
            let new_upcoming: Vec<_> = if frame.play_next == Some(true) {
                added.iter().cloned().chain(upcoming).collect()
            } else {
                upcoming.iter().cloned().chain(added).collect()
            };
            let (sync_payload, flags) = bc_sync_queue_payload(&new_upcoming, &queue_title);
            payload = sync_payload;
            autoplay_hint = Some(flags);
        }
        "queueRemove" => {
            // Solo upcoming, una copia (RemoveUpcoming del Go): el cliente
            // manda videoId y se quita la primera copia esperando; si
            // manda index (índice en la cola comunicada [actual,
            // …upcoming]) se quita esa copia concreta. La actual (índice
            // 0) no se puede quitar, y una pista que solo suena o ya sonó
            // rebota con not_found visible en vez de borrar todas las
            // copias en silencio como antes.
            let video_id = frame.video_id.clone().unwrap_or_default();
            if video_id.is_empty() && frame.index.is_none() {
                bc_error(
                    client,
                    "missing_track",
                    "Queue remove requires videoId or index.",
                );
                return;
            }
            let (current, mut upcoming, queue_title) =
                bc_queue_snapshot(client).unwrap_or((None, Vec::new(), String::new()));
            let offset = usize::from(current.is_some());
            let target = match frame.index {
                Some(index) => usize::try_from(index)
                    .ok()
                    .and_then(|i| i.checked_sub(offset))
                    .filter(|&i| i < upcoming.len())
                    .filter(|&i| video_id.is_empty() || upcoming[i].id() == video_id),
                None => upcoming.iter().position(|t| t.id() == video_id),
            };
            let Some(target) = target else {
                bc_error(client, "not_found", "Track is not in the upcoming queue.");
                return;
            };
            upcoming.remove(target);
            let (sync_payload, flags) = bc_sync_queue_payload(&upcoming, &queue_title);
            payload = sync_payload;
            autoplay_hint = Some(flags);
        }
        "queueClear" => {
            // ClearUpcoming del Go: sin upcoming es error no_upcoming,
            // no éxito con activity.
            let (_c, upcoming, _t) =
                bc_queue_snapshot(client).unwrap_or((None, Vec::new(), String::new()));
            if upcoming.is_empty() {
                bc_error(client, "no_upcoming", "No upcoming tracks to clear.");
                return;
            }
            payload.action = ACTION_QUEUE_CLEAR.into();
        }
        "queueMove" => {
            // MoveUpcoming del Go sobre la cola comunicada: from/to son
            // índices en [actual, …upcoming] y ambos deben caer en la
            // upcoming (con pista sonando, 1..=upcoming.len()). Si el
            // from no nombra el videoId enviado, se mueve la primera
            // copia upcoming de ese videoId, como el Go. from == to es
            // éxito sin mutación. (El gate MayControl de arriba ya cerró
            // el bypass de hostOnlyControl de esta ruta.)
            let (Some(from), Some(to)) = (frame.from_index, frame.to_index) else {
                bc_error(
                    client,
                    "missing_indices",
                    "Queue move requires fromIndex and toIndex.",
                );
                return;
            };
            let (current, mut upcoming, queue_title) =
                bc_queue_snapshot(client).unwrap_or((None, Vec::new(), String::new()));
            let offset = i64::from(current.is_some());
            let video_id = frame.video_id.clone().unwrap_or_default();
            let mut from_upcoming = from - offset;
            if !video_id.is_empty() {
                let names_it = usize::try_from(from_upcoming)
                    .ok()
                    .and_then(|i| upcoming.get(i))
                    .is_some_and(|t| t.id() == video_id);
                if !names_it {
                    match upcoming.iter().position(|t| t.id() == video_id) {
                        Some(i) => from_upcoming = i as i64,
                        None => {
                            bc_error(client, "invalid_move", "Invalid queue indices.");
                            return;
                        }
                    }
                }
            }
            let to_upcoming = to - offset;
            let len = upcoming.len() as i64;
            if from_upcoming < 0 || from_upcoming >= len || to_upcoming < 0 || to_upcoming >= len {
                bc_error(client, "invalid_move", "Invalid queue indices.");
                return;
            }
            if from_upcoming == to_upcoming {
                send_control_activity(server, client, "queueMove").await;
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            let track = upcoming.remove(from_upcoming as usize);
            upcoming.insert(to_upcoming as usize, track);
            let (sync_payload, flags) = bc_sync_queue_payload(&upcoming, &queue_title);
            payload = sync_payload;
            autoplay_hint = Some(flags);
        }
        "next" | "previous" => {
            // Con anfitrión Metrolist el salto no avanza la cola global (solo
            // el anfitrión cambia la pista): el invitado pide la pista
            // siguiente/anterior de la cola del núcleo como sugerencia, y el
            // anfitrión decide con su toggle o el banner. Sin cola que saltar
            // (fin/inicio), el error `end_of_queue` del núcleo sería igual al
            // del Go, así que se deja pasar al flujo normal.
            if let Some(track) = queue_step_track(server, client, action.as_str()).await
                && suggest_to_metro_host(server, client, &[track]).await
            {
                send_control_activity(server, client, &action).await;
                broadcast_bc_state(server, client).await;
                send_direct_state(server, client).await;
                return;
            }
            payload.action = if action == "next" {
                ACTION_SKIP_NEXT.into()
            } else {
                ACTION_SKIP_PREV.into()
            };
        }
        "setMaxMembers" | "roomLimits" => {
            // Control nativo (no playback): muta la extensión BitChord de la
            // sala en el mismo bloque de bloqueo del núcleo y difunde
            // `members` a los sockets BitChord. `setMaxMembers` usa
            // `maxMembers`; `roomLimits` acepta `maxMembers` y
            // `hostOnlyControl`.
            handle_room_limits(server, client, &action, &frame).await;
            return;
        }
        "setHostOnlyControl" => {
            // Control nativo del protocolo Go (protocol.ActionSetHostOnly-
            // Control): el host bloquea o libera el control de la música con
            // `enabled`, y el frame `members` resultante es el que la UI de
            // BitChord lee para su toggle "Solo yo controlo la música".
            // Sin esta acción el frontend mostraba `Unknown action`.
            let Some(enabled) = frame.enabled else {
                let error = ErrorFrame {
                    kind: "error",
                    error: "invalid_control_policy".into(),
                    message: "Host-only control must be enabled or disabled.".into(),
                };
                enqueue_json(client, &error);
                return;
            };
            let Some(room) = client.room() else {
                let error = ErrorFrame {
                    kind: "error",
                    error: "not_in_party".into(),
                    message: "You are not in a party.".into(),
                };
                enqueue_json(client, &error);
                return;
            };
            {
                let _gate = room.sync_gate.lock().await;
                let result = {
                    let mut inner = room.inner.write();
                    if !inner.is_host(client) {
                        Err(error(
                            "not_host",
                            "Only the host can change the control policy",
                        ))
                    } else {
                        inner.bc.host_only_control = enabled;
                        inner.bc.last_activity_ms = server.now_ms();
                        Ok(())
                    }
                };
                if let Err(app) = result {
                    enqueue_json(
                        client,
                        &ErrorFrame {
                            kind: "error",
                            error: map_core_error(app.code).into(),
                            message: app.message,
                        },
                    );
                    return;
                }
                // Sugerencias pendientes de otra era se resuelven con el
                // flag nuevo (ronda 19): democracia auto-aprueba,
                // host-only rechaza con aviso. Gate aún retenido.
                server.resolve_suggestions_for_bc_host(&room);
                server.mark_dirty(&room);
            }
            let (members, max, host_only, sockets) = bc_room_members(server, &room);
            let frame_out = MembersFrame {
                kind: "members",
                members,
                max_members: max,
                host_only_control: host_only,
                server_ms: server.now_ms(),
            };
            broadcast_json(&sockets, &frame_out);
            send_control_activity(server, client, "setHostOnlyControl").await;
            return;
        }
        "setAutoplay" => {
            let Some(enabled) = frame.enabled else {
                bc_error(client, "invalid_autoplay", "setAutoplay requires enabled.");
                return;
            };
            let Some(room) = client.room() else { return };
            {
                let mut inner = room.inner.write();
                if inner.bc.autoplay_enabled != enabled {
                    inner.bc.autoplay_enabled = enabled;
                    // updatedBy también al cambiar autoplay (Go).
                    inner.bc.updated_by = Some(bc_member_id(&inner, &client.id()));
                }
            }
            server.mark_dirty(&room);
            // El cliente lee autoplay del playback: state + activity,
            // no members (ronda 25).
            broadcast_bc_state(server, client).await;
            send_direct_state(server, client).await;
            send_control_activity(server, client, "setAutoplay").await;
            return;
        }
        "kick" => {
            // Expulsión nativa: el núcleo ya implementa kick_user (host) con
            // revocación de tokens y aviso al expulsado; aquí solo se traduce
            // el identificador de BitChord (memberId|userId) al user_id del
            // núcleo y el resultado a frames JSON.
            handle_kick(server, client, &frame).await;
            return;
        }
        _ => {
            let error = ErrorFrame {
                kind: "error",
                error: "unknown_action".into(),
                message: format!("Unknown control action '{action}'"),
            };
            enqueue_json(client, &error);
            return;
        }
    }
    // BitChord trata el cambio de pista como parte de la reproducción: el
    // fin de una canción se publica como `setTrack`+`isPlaying:true` y el
    // `Step(±1)` del Go aplica `SetTrack(..., isPlaying=true)`. Sin
    // opcionales, setTrack/next/previous quedan SONANDO como el Go
    // (ronda 18; antes exigían isPlaying y positionMs explícitos y un
    // next pelado dejaba la sala en pausa). El núcleo Metrolist pausa en
    // cada cambio de pista, así que se encadena PLAY con la posición del
    // frame (0 si no vino); si el frame pide pausa con positionMs, se
    // encadena SEEK para conservar esa posición en pausa.
    let track_change = matches!(action.as_str(), "setTrack" | "next" | "previous")
        && matches!(
            payload.action.as_str(),
            ACTION_CHANGE_TRACK | ACTION_SKIP_NEXT | ACTION_SKIP_PREV
        );
    let wants_playing = frame.is_playing.unwrap_or(true);
    let follow_up = track_change.then(|| {
        if wants_playing {
            pb::PlaybackActionPayload {
                action: ACTION_PLAY.into(),
                track_id: frame
                    .track
                    .as_ref()
                    .map(|t| t.video_id.clone())
                    .unwrap_or_default(),
                position: frame.position_ms.unwrap_or(0).max(0),
                ..Default::default()
            }
        } else {
            pb::PlaybackActionPayload {
                action: ACTION_SEEK.into(),
                track_id: frame
                    .track
                    .as_ref()
                    .map(|t| t.video_id.clone())
                    .unwrap_or_default(),
                position: frame.position_ms.unwrap_or(0).max(0),
                ..Default::default()
            }
        }
    });
    // La acción se aplica con la identidad del emisor (MayControl ya se
    // comprobó arriba; el núcleo lo reverifica bajo su lock) y con los
    // niveles fromAutoplay que el protobuf no transporta.
    let request = wire::DecodedRequest {
        msg_type: MSG_TYPE_PLAYBACK_ACTION.into(),
        payload: payload.encode_to_vec().into(),
        request_id: 0,
    };
    let result = server
        .playback_action_with_autoplay(client, &request, autoplay_hint)
        .await;
    let mut failure = result.err();
    if failure.is_none()
        && let Some(follow_up) = follow_up
        && (wants_playing || frame.position_ms.is_some())
    {
        let follow_request = wire::DecodedRequest {
            msg_type: MSG_TYPE_PLAYBACK_ACTION.into(),
            payload: follow_up.encode_to_vec().into(),
            request_id: 0,
        };
        if let Err(e) = server.playback_action(client, &follow_request).await {
            failure = Some(e);
        }
    }
    let _ = received_at;
    // Difunde el estado resultante a los sockets BitChord de la sala (el
    // broadcast Protobuf ya los excluye) y confirma al emisor.
    broadcast_bc_state(server, client).await;
    send_direct_state(server, client).await;
    if let Some(failure) = failure {
        let code = if action == "previous" && failure.code == "end_of_queue" {
            "start_of_queue"
        } else {
            map_core_error(failure.code)
        };
        bc_error(client, code, &failure.message);
        return;
    }
    let detail = match action.as_str() {
        "setTrack" => frame
            .track
            .as_ref()
            .map(|t| t.title.clone())
            .filter(|t| !t.is_empty())
            .map(|t| format!("Changed the song to \"{t}\"")),
        "queueAdd" => frame
            .tracks
            .as_ref()
            .filter(|t| !t.is_empty())
            .map(|tracks| {
                if tracks.len() == 1 {
                    format!("Added \"{}\" to the queue", tracks[0].title)
                } else {
                    format!(
                        "Added \"{}\" and {} more to the queue",
                        tracks[0].title,
                        tracks.len() - 1
                    )
                }
            }),
        "setQueue" => frame
            .queue
            .as_ref()
            .map(|q| format!("Replaced the queue with {} tracks", q.len())),
        _ => None,
    };
    send_control_activity_detail(server, client, &action, detail).await;
}

/// Difunde un frame `state` a los miembros BitChord de la sala del cliente.
/// Envía el estado actual de la sala al propio emisor como frame `state`.
async fn send_direct_state(server: &Arc<Server>, client: &Arc<Client>) {
    let Some(room) = client.room() else { return };
    let now = server.now_ms();
    let state = {
        let inner = room.inner.read();
        StateFrame {
            kind: "state",
            playback: playback_wire(&inner, now),
            server_ms: now,
        }
    };
    enqueue_json(client, &state);
}

async fn broadcast_bc_state(server: &Arc<Server>, client: &Arc<Client>) {
    let Some(room) = client.room() else { return };
    let now = server.now_ms();
    let members = {
        let inner = room.inner.read();
        inner
            .clients()
            .into_iter()
            .filter(|c| c.is_bitchord())
            .collect::<Vec<_>>()
    };
    if members.is_empty() {
        return;
    }
    let inner = room.inner.read();
    let state = StateFrame {
        kind: "state",
        playback: playback_wire(&inner, now),
        server_ms: now,
    };
    // Ronda 13: el frame `queue` viaja junto al `state`. Un `queueAdd`/
    // `queueRemove` de un invitado BitChord solo actualizaba al emisor en
    // el acto — el anfitrión BitChord veía la cola en el heartbeat de 5 s
    // (hallazgo de la matrix E2E BC↔BC).
    let queue = QueueFrame {
        kind: "queue",
        queue: queue_wire(&inner),
        server_ms: now,
    };
    drop(inner);
    for member in &members {
        enqueue_json(member, &state);
        enqueue_json(member, &queue);
    }
}

/// Traducción de los broadcasts de membresía del núcleo (`user_joined`,
/// `user_left`, `user_disconnected`) a frames JSON: `members` a los sockets
/// BitChord de la sala (el núcleo emite a su lista de clientes de la sala,
/// que aún contiene al miembro marcado; por eso `members` refleja el estado
/// final).
pub fn translate_membership_broadcast(clients: &[Arc<Client>], kind: &str) {
    // Sala de la que procede el aviso: la del primer cliente de la lista.
    let Some(room) = clients.iter().find_map(|c| c.room()) else {
        return;
    };
    let _ = kind;
    let now = wall_ms();
    let inner = room.inner.read();
    let metas = bc_member_metas(&inner);
    let members = members_wire(&inner, &metas);
    let max = effective_max_members(&inner);
    let host_only = inner.bc.host_only_control;
    drop(inner);
    let sockets: Vec<Arc<Client>> = clients
        .iter()
        .filter(|c| c.is_bitchord() && c.room().is_some_and(|r| Arc::ptr_eq(&r, &room)))
        .cloned()
        .collect();
    if sockets.is_empty() {
        return;
    }
    let members_frame = MembersFrame {
        kind: "members",
        members,
        max_members: max,
        host_only_control: host_only,
        server_ms: now,
    };
    broadcast_json(&sockets, &members_frame);
}

/// Versión libre de `Server::bc_metas` para puntos sin acceso a `&Server`
/// (broadcasts del núcleo): los joined_at salen del estado de la sala.
pub(crate) fn bc_member_metas(inner: &RoomInner) -> HashMap<String, BcMemberMeta> {
    let mut metas = inner.bc.members_meta.clone();
    for user in &inner.state.users {
        metas.entry(user.user_id.clone()).or_insert_with(|| {
            let joined = inner
                .disconnected
                .get(&user.user_id)
                .map(|s| s.disconnect_at.unix_ms())
                .unwrap_or(inner.state.last_update);
            BcMemberMeta::legacy_for_user(&user.user_id, joined)
        });
    }
    metas
}

/// Instantánea de membresía para frames `members`: (miembros, maxMembers,
/// hostOnlyControl, sockets BitChord de la sala).
fn bc_room_members(
    _server: &Server,
    room: &Arc<crate::server::Room>,
) -> (Vec<bitchord::MemberWire>, i64, bool, Vec<Arc<Client>>) {
    let inner = room.inner.read();
    let metas = bc_member_metas(&inner);
    let members = members_wire(&inner, &metas);
    let sockets = inner
        .clients()
        .into_iter()
        .filter(|c| c.is_bitchord())
        .collect::<Vec<_>>();
    (
        members,
        effective_max_members(&inner),
        inner.bc.host_only_control,
        sockets,
    )
}

/// Control nativo `setMaxMembers` / `roomLimits`: muta la extensión BitChord
/// de la sala (host) y difunde `members` a los sockets BitChord.
async fn handle_room_limits(
    server: &Arc<Server>,
    client: &Arc<Client>,
    action: &str,
    frame: &IncomingFrame,
) {
    let Some(room) = client.room() else {
        let error = ErrorFrame {
            kind: "error",
            error: "not_in_party".into(),
            message: "You are not in a party.".into(),
        };
        enqueue_json(client, &error);
        return;
    };
    let max_members = frame.max_members;
    // setMaxMembers del Go valida capacidad ANTES que el host.
    if action == "setMaxMembers"
        && max_members.is_none_or(|m| !(BC_MAX_MEMBERS_MIN..=BC_MAX_MEMBERS_MAX).contains(&m))
    {
        bc_error(
            client,
            "invalid_capacity",
            "maxMembers must be between 2 and 10.",
        );
        return;
    }
    let mut host_only_control = frame.host_only_control;
    {
        let _gate = room.sync_gate.lock().await;
        let result = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                Err(error("not_host", "Only the host can change room limits"))
            } else if let Some(max_members) = max_members {
                if !(BC_MAX_MEMBERS_MIN..=BC_MAX_MEMBERS_MAX).contains(&max_members) {
                    Err(error(
                        "invalid_max_members",
                        "maxMembers must be between 2 and 10.",
                    ))
                } else if max_members < inner.members() as i64 {
                    Err(error(
                        "max_members_too_low",
                        "maxMembers cannot be lower than the current member count.",
                    ))
                } else {
                    inner.bc.max_members = max_members;
                    if let Some(value) = host_only_control.take() {
                        inner.bc.host_only_control = value;
                    }
                    inner.bc.last_activity_ms = server.now_ms();
                    Ok(())
                }
            } else if let Some(value) = host_only_control.take() {
                inner.bc.host_only_control = value;
                inner.bc.last_activity_ms = server.now_ms();
                Ok(())
            } else {
                Err(error(
                    "missing_max_members",
                    "setMaxMembers requires maxMembers.",
                ))
            }
        };
        if let Err(app) = result {
            enqueue_json(
                client,
                &ErrorFrame {
                    kind: "error",
                    error: map_core_error(app.code).into(),
                    message: app.message,
                },
            );
            return;
        }
        // Idem setHostOnlyControl: pendientes resueltas con el flag nuevo.
        server.resolve_suggestions_for_bc_host(&room);
        server.mark_dirty(&room);
    }
    let (members, max, host_only, sockets) = bc_room_members(server, &room);
    let members_frame = MembersFrame {
        kind: "members",
        members,
        max_members: max,
        host_only_control: host_only,
        server_ms: server.now_ms(),
    };
    broadcast_json(&sockets, &members_frame);
    send_control_activity(
        server,
        client,
        if max_members.is_some() {
            "setMaxMembers"
        } else {
            "setHostOnlyControl"
        },
    )
    .await;
}

/// Control nativo `kick`: traduce memberId|userId → user_id del núcleo y
/// ejecuta kick_user (revoca tokens, avisa `kicked` Protobuf al expulsado y
/// `user_left` al resto); al expulsado BitChord se le envía `bye`.
async fn handle_kick(server: &Arc<Server>, client: &Arc<Client>, frame: &IncomingFrame) {
    let Some(room) = client.room() else {
        let error = ErrorFrame {
            kind: "error",
            error: "not_in_party".into(),
            message: "You are not in a party.".into(),
        };
        enqueue_json(client, &error);
        return;
    };
    // Orden del Go: host primero, luego miembro válido.
    if !room.inner.read().is_host(client) {
        bc_error(client, "host_only", "Only the host can kick members.");
        return;
    }
    let target_id = frame
        .member_id
        .clone()
        .or(frame.user_id.clone())
        .unwrap_or_default();
    if target_id.is_empty() {
        bc_error(
            client,
            "invalid_member",
            "Kick requires memberId or userId.",
        );
        return;
    }
    // memberId real de la meta (ronda 24) o userId → user_id del núcleo.
    let target_id = {
        let inner = room.inner.read();
        if inner.state.users.iter().any(|u| u.user_id == target_id) {
            target_id
        } else {
            inner
                .bc
                .members_meta
                .iter()
                .find(|(_, m)| m.member_id == target_id)
                .map(|(id, _)| id.clone())
                .unwrap_or(target_id)
        }
    };
    if target_id == client.id() {
        bc_error(client, "invalid_member", "You cannot kick yourself.");
        return;
    }
    if !room
        .inner
        .read()
        .state
        .users
        .iter()
        .any(|u| u.user_id == target_id)
    {
        bc_error(client, "not_found", "Member not found.");
        return;
    }
    let reason = frame
        .reason
        .clone()
        .unwrap_or_else(|| "Kicked by the host".into());
    let request = wire::encode_envelope(
        MSG_TYPE_KICK_USER,
        pb::KickUserPayload {
            user_id: target_id.clone(),
            reason: reason.clone(),
        }
        .encode_to_vec(),
        0,
        false,
    );
    // Capturar al expulsado antes del kick para enviarle el bye.
    let target_client = {
        let inner = room.inner.read();
        inner.clients.get(&target_id).cloned()
    };
    server
        .handle_message(client, request, server.now_ms())
        .await;
    // bye{kicked} al expulsado BitChord (su cliente aplica auto-baneo de
    // 24 h al recibirlo, como en el Go) y cierre de su socket.
    let kicked_ok = {
        let inner = room.inner.read();
        !inner.clients.contains_key(&target_id) && !inner.disconnected.contains_key(&target_id)
    };
    if kicked_ok
        && let Some(target) = target_client
        && target.is_bitchord()
    {
        enqueue_json(
            &target,
            &serde_json::json!({
                "type": "bye",
                "reason": "kicked",
                "message": reason,
            }),
        );
        target.close(1008, "kicked");
    }
    // bye al expulsado (si sigue conectado por WS) y members al resto.
    if let Some(raw) = client.take_message() {
        match wire::decode_request(raw.clone())
            .ok()
            .and_then(|m| (m.msg_type == MSG_TYPE_ERROR).then_some(m))
        {
            Some(error_reply) => {
                if let Ok(e) = error_reply.decode_payload::<pb::ErrorPayload>() {
                    let error = ErrorFrame {
                        kind: "error",
                        error: map_core_error(&e.code).into(),
                        message: e.message,
                    };
                    enqueue_json(client, &error);
                }
            }
            None => {
                client.enqueue(raw);
            }
        }
    }
    let (members, max, host_only, sockets) = bc_room_members(server, &room);
    let members_frame = MembersFrame {
        kind: "members",
        members,
        max_members: max,
        host_only_control: host_only,
        server_ms: server.now_ms(),
    };
    broadcast_json(&sockets, &members_frame);
    if kicked_ok {
        send_control_activity(server, client, "kick").await;
    }
}

/// Un tick del heartbeat: difunde un frame `state` a todos los sockets
/// BitChord de todas las salas activas (paridad con el backend Go, que
/// reenvía el playback completo cada 5 s).
pub fn heartbeat_once(server: &Arc<Server>) {
    let rooms = server
        .registry
        .read()
        .rooms
        .values()
        .cloned()
        .collect::<Vec<_>>();
    for room in rooms {
        let now = server.now_ms();
        // Snapshot+encolado bajo el mismo read (ronda 26): antes una
        // mutación podía colar el state nuevo entre ambos y el cliente
        // recibía este viejo después, retrocediendo hasta el próximo
        // heartbeat. try_lock del gate además: si una mutación está en
        // curso, este tick se salta (el broadcast de la mutación ya
        // lleva el estado nuevo).
        let Ok(_gate) = room.sync_gate.try_lock() else {
            continue;
        };
        let inner = room.inner.read();
        let sockets: Vec<_> = inner
            .clients()
            .into_iter()
            .filter(|c| c.is_bitchord())
            .collect();
        if sockets.is_empty() {
            continue;
        }
        let frame = StateFrame {
            kind: "state",
            playback: playback_wire(&inner, now),
            server_ms: now,
        };
        for socket in &sockets {
            enqueue_json(socket, &frame);
        }
    }
}

fn incoming_track_info(track: &crate::bitchord::IncomingTrack) -> TrackInfo {
    TrackInfo {
        id: track.video_id.clone(),
        title: track.title.clone(),
        artist: track.artist.clone(),
        album: String::new(),
        duration: track.duration_ms,
        thumbnail: track.thumbnail_url.clone(),
        suggested_by: String::new(),
        from_autoplay: track.from_autoplay,
        isrc: String::new(),
    }
}

fn map_core_error(code: &str) -> &'static str {
    match code {
        "not_host" => "host_only",
        "rate_limited" => "rate_limited",
        "queue_full" => "queue_full",
        "invalid_track_info" | "missing_track_info" => "invalid_track",
        "no_track" => "missing_track",
        "stale_track" => "not_found",
        "queue_too_large" => "queue_full",
        "invalid_max_members" | "missing_max_members" => "invalid_capacity",
        "max_members_too_low" => "party_too_small",
        "user_not_found" => "not_found",
        "cannot_kick_self" => "invalid_member",
        "end_of_queue" => "end_of_queue",
        "duplicate_track" | "duplicate_suggestion" => "duplicate_track",
        "not_in_room" => "not_in_party",
        "invalid_position" => "invalid_position",
        _ => "unknown_action",
    }
}

/// Resuelve la pista destino de un `next` de BitChord sobre la upcoming
/// del núcleo: su cabeza. `previous` no tiene destino en el modelo
/// upcoming (sin historial) y devuelve `None`, así que el flujo normal
/// rebota con `end_of_queue` visible. También `None` sin upcoming.
async fn queue_step_track(
    _server: &Arc<Server>,
    client: &Arc<Client>,
    action: &str,
) -> Option<bitchord::IncomingTrack> {
    if action != "next" {
        return None;
    }
    let room = client.room()?;
    let inner = room.inner.read();
    let track = inner.state.queue().first()?;
    let info = track.to_info();
    Some(bitchord::IncomingTrack {
        video_id: info.id,
        title: info.title,
        artist: info.artist,
        duration_ms: info.duration,
        thumbnail_url: info.thumbnail,
        from_autoplay: info.from_autoplay,
    })
}

/// Colaboración cross-protocol en host-only (ronda 19): cuando el emisor
/// BitChord es un invitado, `hostOnlyControl` está activo y el anfitrión
/// es Metrolist, las acciones que piden pista (`queueAdd`, `setTrack`,
/// `next`) se entregan como SUGERENCIA a su banner en lugar de mutar el
/// estado o rebotar con `host_only`: el ajuste «Aprobar automáticamente
/// sugerencias» de la app anfitriona decide. En democracia no se llama:
/// el invitado controla directo (con el filtro anti-eco de la ronda 16
/// aplicado en la vía directa). Devuelve `true` cuando la(s) pista(s) se
/// entregó como sugerencia (la acción original no debe continuar).
async fn suggest_to_metro_host(
    server: &Arc<Server>,
    client: &Arc<Client>,
    tracks: &[bitchord::IncomingTrack],
) -> bool {
    let Some(room) = client.room() else {
        return false;
    };
    // Solo invitados en host-only; el anfitrión BitChord muta su propia
    // sala y en democracia el invitado controla directo (ronda 19).
    let (is_host, host_only, host) = {
        let inner = room.inner.read();
        (
            inner.is_host(client),
            inner.host_only_control(),
            inner.host.clone(),
        )
    };
    if is_host || !host_only {
        return false;
    }
    // Colaboración solo con anfitrión Metrolist de verdad (ni BitChord ni
    // Mochy): ronda 18, un anfitrión Mochy se trataba como Metrolist y el
    // invitado BitChord sugería en vez de encolar directo, aunque Mochy
    // no tiene el invariante de solo-el-host ni banner de aprobación del
    // mismo tipo. Con anfitrión Mochy/BitChord (o sin anfitrión) manda
    // MayControl y la acción entra directa.
    if !host.filter(|h| !h.is_bitchord() && !h.is_mochy()).is_some() {
        return false;
    }
    // Una sugerencia por pista (el núcleo deduplica por pista+usuario).
    // Ronda 16 — filtro anti-eco: la app BitChord publica el FIN de una
    // canción como `setTrack` de la pista que acaba de sonar (protocolo Go:
    // fin de canción = SetTrack(siguiente, isPlaying=true)). Sin este filtro,
    // ese eco llegaba como sugerencia, el toggle de aprobación automática la
    // reencolaba al frente y la sala caía en bucle infinito con las mismas
    // canciones. Una pista que el emisor ya reprodujo en la sala es eco de
    // estado, no una intención de usuario: se descarta.
    let (echoes, fresh): (Vec<_>, Vec<_>) = tracks.iter().partition(|track| {
        let id = track.video_id.as_str();
        has_played(&room.inner.read(), id)
    });
    if echoes.is_empty() && fresh.is_empty() {
        return false;
    }
    for track in fresh {
        let info = pb::TrackInfo::from(&incoming_track_info(track));
        let payload = pb::SuggestTrackPayload {
            track_info: Some(info),
        };
        let request =
            wire::encode_envelope(MSG_TYPE_SUGGEST_TRACK, payload.encode_to_vec(), 0, false);
        // La sugerencia se envía con la identidad del emisor BitChord: el
        // núcleo la registra y notifica SUGGESTION_RECEIVED al anfitrión
        // Metrolist (el host decide con su toggle o banner).
        server
            .handle_message(client, request.clone(), server.now_ms())
            .await;
        // Consumir el posible error de vuelta (duplicada/límite) para no
        // ensuciar la cola del emisor: para BitChord la pista ya "se envió".
        while client.take_message().is_some() {}
    }
    true
}

/// Difunde un frame `activity` con el detalle textual del original Go.
async fn send_control_activity(server: &Arc<Server>, client: &Arc<Client>, action: &str) {
    send_control_activity_detail(server, client, action, None).await;
}

async fn send_control_activity_detail(
    server: &Arc<Server>,
    client: &Arc<Client>,
    action: &str,
    detail_override: Option<String>,
) {
    let Some(room) = client.room() else { return };
    let now = server.now_ms();
    let (name, members) = {
        let inner = room.inner.read();
        let name = inner
            .state
            .users
            .iter()
            .find(|u| u.user_id == client.id())
            .map(|u| u.username.clone())
            .unwrap_or_default();
        (
            name,
            inner
                .clients()
                .into_iter()
                .filter(|c| c.is_bitchord())
                .collect::<Vec<_>>(),
        )
    };
    let detail = detail_override.unwrap_or_else(|| {
        match action {
            "play" => "Started playback",
            "pause" => "Paused playback",
            "seek" => "Changed the playback position",
            "queueClear" => "Cleared upcoming tracks",
            "queueRemove" => "Removed a track from the queue",
            "next" => "Skipped to the next song",
            "previous" => "Went back to the previous song",
            "queueMove" => "Reordered the upcoming queue",
            "kick" => "Removed a listener from the party",
            "setMaxMembers" => "Changed the party size",
            "setAutoplay" => "Changed AutoPlay",
            other => return_activity_default(other),
        }
        .to_owned()
    });
    let activity = ActivityFrame {
        kind: "activity",
        action: action.to_string(),
        by: name,
        detail,
        at_ms: now,
    };
    broadcast_json(&members, &activity);
}

fn return_activity_default(other: &str) -> &str {
    // Sin título/conteo conocidos, el Go usa el nombre de la acción.
    other
}

/// Difunde un frame JSON a una lista de sockets (solo BitChord; los sockets
/// Metrolist ignoran frames texto JSON — su decodificador los rechaza sin
/// efecto secundario).
fn broadcast_json(clients: &[Arc<Client>], frame: &impl serde::Serialize) {
    for client in clients {
        // Solo sockets BitChord: los Metrolist reciben Protobuf del núcleo.
        if client.is_bitchord() {
            enqueue_json(client, frame);
        }
    }
}

/// Notifica `state` y `queue` a los sockets BitChord de una sala tras un
/// cambio aplicado por el núcleo (p. ej. `approve_suggestion`, que difunde
/// Protobuf a los Metrolist pero deja a los BitChord a la espera del
/// heartbeat de 5 s). Emite ambos frames con el mismo `server_ms` para que
/// la línea de playhead (`positionMs + serverNow - anchorMs`) no salte.
pub async fn notify_bc_state_and_queue(room: &crate::server::Room, now_ms: i64) {
    notify_bc_state_and_queue_sync(room, now_ms);
}

/// Variante síncrona para rutas del núcleo que ya retienen el `sync_gate`
/// (resolución de sugerencias/joins al cambiar de anfitrión, ronda 19):
/// encolar frames JSON no espera nada.
pub(crate) fn notify_bc_state_and_queue_sync(room: &crate::server::Room, now_ms: i64) {
    let inner = room.inner.read();
    let members: Vec<_> = inner
        .clients()
        .into_iter()
        .filter(|c| c.is_bitchord())
        .collect();
    if members.is_empty() {
        return;
    }
    let (state, queue) = {
        (
            StateFrame {
                kind: "state",
                playback: playback_wire(&inner, now_ms),
                server_ms: now_ms,
            },
            QueueFrame {
                kind: "queue",
                queue: queue_wire(&inner),
                server_ms: now_ms,
            },
        )
    };
    broadcast_json(&members, &state);
    broadcast_json(&members, &queue);
}

// ------------------- Gancho de traducción del broadcast núcleo ---------------

/// Mensaje de saludo del WS BitChord tras un upgrade correcto.
pub fn welcome_frame(
    server: &Server,
    inner: &RoomInner,
    metas: &HashMap<String, BcMemberMeta>,
    user_id: &str,
) -> WelcomeFrame<'static> {
    let now = server.now_ms();
    let mut you = members_wire(inner, metas)
        .into_iter()
        .find(|m| m.user_id == user_id)
        .unwrap_or_default();
    // Se clona el MemberWire porque WelcomeFrame pide datos propios.
    let _ = &mut you;
    WelcomeFrame {
        kind: "welcome",
        you,
        party: party_wire(inner, metas, now),
        server_ms: now,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validacion_join_como_go() {
        let body = |json: serde_json::Value| {
            JoinRequestBody::parse(&serde_json::to_vec(&json).unwrap()).unwrap()
        };
        let ok = body(serde_json::json!({
            "userId": " u1 ", "deviceId": "d1", "displayName": " Ana ",
            "avatarUrl": "  ", "maxMembers": 5
        }));
        let valid = validate_join_body(&ok).unwrap();
        assert_eq!(valid.user_id, "u1");
        assert_eq!(valid.display_name, "Ana");
        assert!(valid.avatar_url.is_none());
        for (json, message) in [
            (
                serde_json::json!({"deviceId":"d","displayName":"A"}),
                "userId must be between 1 and 128 characters",
            ),
            (
                serde_json::json!({"userId":"u","displayName":"A"}),
                "deviceId must be between 1 and 128 characters",
            ),
            (
                serde_json::json!({"userId":"u","deviceId":"d","displayName":"x".repeat(81)}),
                "displayName must be between 1 and 80 characters",
            ),
            (
                serde_json::json!({"userId":"u","deviceId":"d","displayName":"A","avatarUrl":"ftp://x"}),
                "avatarUrl must be an http(s) URL of at most 1000 characters",
            ),
            (
                serde_json::json!({"userId":"u","deviceId":"d","displayName":"A","maxMembers":99}),
                "maxMembers must be between 2 and 10",
            ),
        ] {
            assert_eq!(validate_join_body(&body(json)).err(), Some(message));
        }
    }

    #[test]
    fn presence_e_invite_como_go() {
        assert!(valid_presence_uuid("123e4567-e89b-12d3-a456-426614174000"));
        assert!(!valid_presence_uuid("nope"));
        let mut tracker = PresenceTracker::default();
        tracker.report("id1", "android", true, 1_000, 300);
        tracker.report("id2", "browser", true, 1_000, 300);
        assert_eq!(tracker.counts(2_000, 300), (1, 0, 1));
        tracker.report("id1", "android", false, 2_000, 300);
        assert_eq!(tracker.counts(2_000, 300), (0, 0, 1));
        // Ventana intervalo+90 s expirada.
        assert_eq!(tracker.counts(2_000 + 391_000, 300), (0, 0, 0));
        let html = invite_html(
            "123456",
            Some((2, Some("Tema - Artista".into()))),
            "https://h.example",
        );
        assert!(html.contains("intent://party/123456?server=https%3A%2F%2Fh.example"));
        assert!(html.contains("Listen Together • 2 in party"));
        let html = invite_html("<x>", None, "https://h.example");
        assert!(html.contains("Party Not Found") && html.contains("&lt;x&gt;"));
    }

    #[test]
    fn member_id_aleatorio_por_membresia() {
        let a = BcMemberMeta::new(1, None, "A");
        let b = BcMemberMeta::new(1, None, "A");
        assert_eq!(a.member_id.len(), 16);
        assert!(a.member_id.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a.member_id, b.member_id);
    }
}
