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
    validation::{sanitize_string, valid_track_id},
    wire::{self, pb},
};
use bytes::Bytes;
use http::{Request, Response, StatusCode, header};
use http_body_util::Full;
use prost::Message;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Weak, atomic::Ordering},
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
/// Ventana del límite de ráfaga.
pub const MOCHY_BURST_WINDOW: Duration = Duration::from_secs(5);
/// Plazo para el primer `hello` tras abrir el WS (ronda 20: antes un
/// socket mudo ocupaba conexión hasta el idle de 15 min).
pub const MOCHY_HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// Intervalo mínimo entre frames `pos` retransmitidos por cliente.
pub const MOCHY_POS_INTERVAL: Duration = Duration::from_millis(125);
/// Controles l2g por segundo (ronda 21), sobre el burst general de
/// 80/5 s: play/state/next/settings/kick/transfer/end/suggest/seat.
pub const MOCHY_CONTROL_RATE_LIMIT: usize = 25;

/// Posición espacial de un miembro en la sala roomBased (`pos` l2g).
#[derive(Clone, Copy, Debug, Default)]
pub struct MochyPos {
    pub x: f64,
    pub z: f64,
    pub yaw: f64,
}

/// Extensión de sala para el protocolo Mochy l2g: tamaño pedido, modo
/// roomBased, password de sala, hostKey rotatorio, asientos, barrera de
/// arranque con generación, velocidad, siguiente pista anunciada,
/// posiciones y espectadores. La parte de política (size/password/
/// hostKey/asientos/next/isrc/speed) persiste en redb desde la ronda 21;
/// barrera/posiciones/espectadores son efímeros. Se crea al nacer la
/// sala por REST Mochy o, sin cupo,
/// cuando el primer socket Mochy entra en una sala de otro protocolo.
#[derive(Clone, Debug)]
pub struct MochyRoomExt {
    pub size: i64,
    /// ¿`size` es cupo duro de sala? Solo si la sala nació Mochy o su
    /// anfitrión Mochy lo fijó con `settings{size}` (ronda 20): una sala
    /// nacida en Metrolist/BitChord no se capa retroactivamente por el
    /// size de presentación que ve la cara Mochy.
    pub size_cap: bool,
    pub room_based: bool,
    pub password: String,
    pub host_key: String,
    pub seats: Vec<Option<String>>,
    /// Metadatos de presentación (avatar/handle) por memberId, tal como
    /// los trae el `hello` (Mochy solo los envía en salas locales; si
    /// llegan, los members del `welcome`/`members` los muestran).
    pub avatars: HashMap<String, (String, String)>,
    /// Posición espacial por memberId (`pos`), para members/welcome.
    pub positions: HashMap<String, MochyPos>,
    /// Espectadores sin asiento que reciben los broadcasts de la sala.
    pub spectators: Vec<Weak<Client>>,
    /// Siguiente pista anunciada (`next` limpio del anfitrión o cabeza
    /// de la cola del núcleo), para welcome y precarga.
    pub next_track: Option<serde_json::Value>,
    /// ISRC por trackId visto en frames Mochy: el protobuf no lo
    /// transporta y el primer broadcast del núcleo sale antes de que el
    /// adaptador lo reinyecte en el registro (ronda 20).
    pub isrc_by_track: HashMap<String, String>,
    /// Artistas originales por trackId (ronda 23): sidecar sin pérdida
    /// frente al join ", " del núcleo; solo se usa si el join guardado
    /// coincide con el artista actual (nadie lo editó por otra cara).
    pub artists_by_track: HashMap<String, Vec<String>>,
    /// ¿`next_track` es anuncio del anfitrión aún no en cola? Si entró
    /// en cola, la cabeza manda y un vaciado ajeno no lo resucita.
    pub next_from_host: bool,
    /// Velocidad de reproducción fijada por el anfitrión (`state.speed`).
    pub speed: f64,
    /// Barrera de arranque: invitados que aún no han respondido `ready`
    /// al `load` de la generación vigente (memberId → instante).
    pub pending_ready: HashMap<String, i64>,
    /// Generación de la barrera: cada play/resume/pausa/cambio la mueve;
    /// un `ready` o un `start` de una generación vieja se ignora y nunca
    /// resucita una pausa o una pista ya cambiada (ronda 20).
    pub barrier_gen: u64,
    /// Revisión del núcleo al abrir la barrera vigente.
    pub barrier_rev: Option<u64>,
    /// Pista y posición que la barrera vigente debe arrancar.
    pub barrier_track_id: String,
    pub barrier_position: i64,
    /// ¿Hay una barrera esperando `ready`? (el `waiting` del state).
    pub barrier_waiting: bool,
    /// Instantante de arranque común (`atServerMs`) de la pista actual,
    /// si la barrera lo fijó — el `state` l2g lo lleva como `at` mientras
    /// es futuro para que la app calcule la posición exacta.
    pub start_at: Option<i64>,
}

impl Default for MochyRoomExt {
    fn default() -> Self {
        Self {
            size: 4,
            size_cap: false,
            room_based: false,
            password: String::new(),
            host_key: String::new(),
            seats: vec![None; 4],
            avatars: HashMap::new(),
            positions: HashMap::new(),
            spectators: Vec::new(),
            next_track: None,
            isrc_by_track: HashMap::new(),
            artists_by_track: HashMap::new(),
            next_from_host: false,
            speed: 1.0,
            pending_ready: HashMap::new(),
            barrier_gen: 0,
            barrier_rev: None,
            barrier_track_id: String::new(),
            barrier_position: 0,
            barrier_waiting: false,
            start_at: None,
        }
    }
}

impl MochyRoomExt {
    /// Limpia todo rastro de un miembro (leave/kick/expiración): asiento,
    /// avatar/handle, posición y pendiente de barrera.
    pub fn forget_member(&mut self, id: &str) {
        for seat in self.seats.iter_mut() {
            if seat.as_deref() == Some(id) {
                *seat = None;
            }
        }
        self.avatars.remove(id);
        self.positions.remove(id);
        self.pending_ready.remove(id);
    }
    /// Cancela la barrera vigente moviendo la generación: la tarea que
    /// la esperaba verá otra generación y no emitirá `start`.
    pub fn cancel_barrier(&mut self) {
        self.barrier_gen = self.barrier_gen.wrapping_add(1);
        self.pending_ready.clear();
        self.barrier_waiting = false;
        self.barrier_rev = None;
        self.start_at = None;
    }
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
        let password = sanitize_mochy_password(parsed["password"].as_str().unwrap_or_default());
        // Nombre vacío/no-string ya no se traduce a un 503 engañoso.
        let host_name = sanitize_string(parsed["name"].as_str().unwrap_or_default(), 32);
        let host_name = if host_name.is_empty() {
            "Host".to_owned()
        } else {
            host_name
        };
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
                // Sala nacida Mochy: su size es cupo duro para todos los
                // protocolos (ronda 20).
                size_cap: true,
                room_based,
                password,
                host_key: host_key.clone(),
                seats: vec![None; size as usize],
                ..MochyRoomExt::default()
            });
        }
        self.mark_dirty(&room);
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
        source: &str,
    ) -> Response<Body> {
        let normalized = normalize_code(raw_code);
        let Some((code, room)) = self.resolve_mochy_room(raw_code) else {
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
                "no_such_room",
                "No room with that code.",
            );
        };
        if self.alias_join_blocked(source, &normalized) {
            return json_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "Too many failed join attempts; try again in a few minutes.",
            );
        }
        // X-Room-Password (ronda 23): si el cliente la manda y no
        // coincide, 401 visible; ausente se responde la info como
        // siempre (el flujo real primero lee needsPassword y la
        // password se exige en el hello).
        if let Some(given) = request
            .headers()
            .get("x-room-password")
            .and_then(|h| h.to_str().ok())
        {
            let expected = room
                .inner
                .read()
                .mochy
                .as_ref()
                .map_or_else(String::new, |e| e.password.clone());
            if sanitize_mochy_password(given) != expected {
                return json_error(
                    StatusCode::UNAUTHORIZED,
                    "bad_password",
                    "Wrong room password.",
                );
            }
        }
        self.alias_join_succeeded(source, &normalized);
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
    pub(crate) fn mochy_ws_client(&self, code: &str, source: &str) -> Option<Arc<Client>> {
        if self.registry.read().clients.len() >= MAX_CLIENTS {
            return None;
        }
        let room = self.registry.read().rooms.get(code).cloned()?;
        let client = self.new_client(source.to_owned(), "mochy-ws");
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
    // Ronda 20: plazo para el primer hello y límite de ráfaga
    // (BurstLimit de LocalRoom), antes definidos pero no aplicados.
    let hello_deadline = tokio::time::Instant::now() + MOCHY_HELLO_TIMEOUT;
    let mut welcomed = false;
    let mut burst: VecDeque<tokio::time::Instant> = VecDeque::new();
    let mut control_rate =
        crate::client::SlidingRateLimiter::new(MOCHY_CONTROL_RATE_LIMIT, Duration::from_secs(1));
    let timer = tokio::time::sleep_until(crate::websocket::idle_timer_deadline(deadline));
    tokio::pin!(timer);
    let mut next_ping = tokio::time::Instant::now() + PING_INTERVAL;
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
        // Despachar la cola con un solo deadline para el lote (ronda 21).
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
                        // Límite de ráfaga: 80 frames / 5 s por socket.
                        let now = tokio::time::Instant::now();
                        while burst
                            .front()
                            .is_some_and(|at| now.duration_since(*at) >= MOCHY_BURST_WINDOW)
                        {
                            burst.pop_front();
                        }
                        burst.push_back(now);
                        // Rate-limit de controles (ronda 21) sobre el burst.
                        let kind = serde_json::from_slice::<serde_json::Value>(&data)
                            .ok()
                            .and_then(|v| v["t"].as_str().map(str::to_owned))
                            .unwrap_or_default();
                        let is_control = matches!(
                            kind.as_str(),
                            "play"
                                | "state"
                                | "next"
                                | "settings"
                                | "kick"
                                | "transfer"
                                | "end"
                                | "suggest"
                                | "unsuggest"
                                | "approve"
                                | "seat"
                        );
                        let control_decision = if is_control {
                            control_rate.accept(std::time::Instant::now())
                        } else {
                            crate::client::RateDecision::Allowed
                        };
                        if burst.len() > MOCHY_BURST_LIMIT {
                            mochy_error(&client, "burst_limit", None);
                            client.close(4008, "burst_limit");
                            // Sin break: la siguiente vuelta drena el
                            // error y emite el close bien formado.
                        } else if control_decision != crate::client::RateDecision::Allowed {
                            if control_decision == crate::client::RateDecision::RejectedNotify {
                                mochy_error(&client, "rate_limited", Some(&kind));
                            }
                        } else if handle_mochy_frame(&server, &client, data).await {
                            welcomed = true;
                        }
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
                    let sent = client.last_ping_sent.load(Ordering::Relaxed);
                    if sent > 0 {
                        client
                            .rtt_ms
                            .store(received_at.saturating_sub(sent).max(1), Ordering::Relaxed);
                    }
                    deadline = tokio::time::Instant::now()
                        + Duration::from_millis(crate::bitchord_api::BC_IDLE_TIMEOUT_MS);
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
        if !welcomed && now >= hello_deadline {
            mochy_error(&client, "hello_timeout", Some("hello"));
            client.close(4008, "hello_timeout");
            // Drenar el error antes de cerrar (siguiente vuelta lo escribe
            // y el bloque is_closed emite el close).
            if client.is_closed() {
                continue;
            }
            break;
        }
        let wake = if welcomed {
            deadline.min(next_ping)
        } else {
            deadline.min(hello_deadline).min(next_ping)
        };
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

/// Encola un frame JSON (trama texto) en la cola de salida del cliente.
/// Con la cola llena (ronda 20) un frame crítico (`start`/`load`/`bye`/
/// `welcome`) desaloja frames superseded (`pos`/`state`/`members`/
/// `suggestions`/`next`) y, si ni así cabe, cierra el socket para que
/// reconecte y resincronice — antes el `start` se perdía en silencio y
/// la sala quedaba muda para ese invitado. Un `pos` con cola llena se
/// descarta sin más (es efímero).
pub(crate) fn mochy_enqueue_json(client: &Client, frame: &impl serde::Serialize) -> bool {
    let Ok(json) = serde_json::to_vec(frame) else {
        return false;
    };
    // Tipo del frame para la política de desalojo (sin reparsear: se
    // busca el discriminador en los primeros bytes).
    let kind = serde_json::from_slice::<serde_json::Value>(&json)
        .ok()
        .and_then(|v| v["t"].as_str().map(str::to_owned))
        .unwrap_or_default();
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
    client.enqueue_json_frame(out.freeze(), json.len(), &kind)
}

/// Procesa una trama JSON completa del WS Mochy. Devuelve `true` si el
/// frame fue un `hello` que dejó al socket dentro (miembro o
/// espectador), para el plazo de hello del bucle.
pub(crate) async fn handle_mochy_frame(
    server: &Arc<Server>,
    client: &Arc<Client>,
    payload: Bytes,
) -> bool {
    if payload.len() > MOCHY_MAX_MESSAGE_BYTES {
        mochy_error(client, "too_large", None);
        return false;
    }
    let message: serde_json::Value = match serde_json::from_slice(&payload) {
        Ok(message) => message,
        Err(_) => {
            mochy_error(client, "bad_message", None);
            return false;
        }
    };
    let kind = message["t"].as_str().unwrap_or_default().to_owned();
    // Espectador: solo ping/hello/leave; el resto rebota visible.
    if client.is_mochy_spectator() && !matches!(kind.as_str(), "ping" | "hello" | "leave") {
        mochy_error(client, "spectator", Some(&kind));
        return false;
    }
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
            false
        }
        "hello" => {
            mochy_hello(server, client, &message).await;
            client.room().is_some() || client.is_mochy_spectator()
        }
        "seat" => {
            mochy_seat(server, client, &message).await;
            false
        }
        "pos" => {
            mochy_pos(server, client, &message);
            false
        }
        "ready" => {
            mochy_ready(server, client, &message).await;
            false
        }
        "suggest" => {
            mochy_suggest(server, client, &message).await;
            false
        }
        "unsuggest" => {
            mochy_unsuggest(server, client, &message).await;
            false
        }
        "approve" => {
            mochy_approve(server, client, &message).await;
            false
        }
        "leave" => {
            mochy_leave(server, client).await;
            false
        }
        _ if is_host_control(&kind) => {
            mochy_host_control(server, client, &message).await;
            false
        }
        _ => {
            mochy_error(client, "unknown", Some(&kind));
            false
        }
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
pub(crate) fn mochy_enqueue_error(client: &Client, code: &str, about: Option<&str>) {
    mochy_error(client, code, about);
}

fn mochy_error(client: &Client, code: &str, about: Option<&str>) {
    let mut frame = serde_json::json!({ "t": "error", "code": code });
    if let Some(about) = about {
        frame["about"] = serde_json::Value::String(about.to_owned());
    }
    mochy_enqueue_json(client, &frame);
}

/// Password de sala saneado igual en create/settings/hello/restore
/// (ronda 23): antes create guardaba crudo y una password larga o con
/// controles funcionaba al crear y fallaba tras reinicio/settings.
pub(crate) fn sanitize_mochy_password(raw: &str) -> String {
    sanitize_string(raw, 128)
}

/// URL https con host de verdad (ronda 23): `https://` a secas o con
/// espacios/controles no es carátula ni avatar válido.
pub(crate) fn valid_https_url(raw: &str) -> bool {
    let Some(rest) = raw.strip_prefix("https://") else {
        return false;
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
    !host.is_empty() && host.contains('.') && !raw.chars().any(|c| c.is_whitespace() || c < ' ')
}

/// ISRC normalizado (ronda 23): 12 alfanuméricos sin guiones en
/// mayúsculas; cualquier otra cosa se descarta en vez de viajar.
pub(crate) fn normalize_isrc(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .filter(|c| *c != '-' && !c.is_whitespace())
        .collect::<String>()
        .to_ascii_uppercase();
    (cleaned.len() == 12 && cleaned.bytes().all(|b| b.is_ascii_alphanumeric())).then_some(cleaned)
}

/// Cota de sidecars por pista (isrc/artistas): desaloja una entrada
/// ajena al superar el tope, como el restore ya hacía con 128.
fn cap_sidecar<V>(map: &mut HashMap<String, V>, keep: &str) {
    while map.len() > 128 {
        let Some(victim) = map.keys().find(|k| k.as_str() != keep).cloned() else {
            break;
        };
        map.remove(&victim);
    }
}

/// `cleanTrack` de LocalRoom: valida y sanea un SharedTrack entrante.
/// `None` si el `yt` es nulo/inválido o falta título — el llamador
/// responde `bad_track` visible y NO toca el núcleo ni la barrera
/// (antes un play inválido disparaba load/start de la pista vieja).
/// `thumb` solo https (invariante 5); album/isrc se conservan.
pub(crate) fn clean_track_pub(track: &serde_json::Value) -> Option<serde_json::Value> {
    clean_track(track)
}
fn clean_track(track: &serde_json::Value) -> Option<serde_json::Value> {
    let yt = track["yt"].as_str().unwrap_or_default().trim();
    if !valid_track_id(yt) {
        return None;
    }
    let title = sanitize_string(
        track["title"].as_str().unwrap_or_default(),
        MAX_TRACK_TITLE_LENGTH,
    );
    if title.is_empty() {
        return None;
    }
    let artists: Vec<String> = track["artists"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str())
                .map(|v| sanitize_string(v, MAX_TRACK_ARTIST_LENGTH))
                .filter(|v| !v.is_empty())
                .take(10)
                .collect()
        })
        .unwrap_or_default();
    let duration = track["durationMs"]
        .as_i64()
        .unwrap_or(0)
        .clamp(0, MAX_TRACK_DURATION);
    let mut obj = serde_json::json!({
        "yt": yt,
        "title": title,
        "artists": artists,
    });
    // durationMs ausente si se desconoce (ronda 23, paridad BitChord):
    // un 0 podía leerse como «ya terminó».
    if duration > 0 {
        obj["durationMs"] = serde_json::Value::from(duration);
    }
    let thumb = sanitize_string(
        track["thumb"].as_str().unwrap_or_default(),
        MAX_TRACK_URL_LENGTH,
    );
    if valid_https_url(&thumb) {
        obj["thumb"] = serde_json::Value::String(thumb);
    }
    let album = sanitize_string(
        track["album"].as_str().unwrap_or_default(),
        MAX_TRACK_ARTIST_LENGTH,
    );
    if !album.is_empty() {
        obj["album"] = serde_json::Value::String(album);
    }
    if let Some(isrc) = normalize_isrc(track["isrc"].as_str().unwrap_or_default()) {
        obj["isrc"] = serde_json::Value::String(isrc);
    }
    Some(obj)
}

/// SharedTrack limpio → TrackInfo del núcleo (el isrc no cabe en el
/// protobuf: lo reinyecta `preserve_isrc` tras la mutación).
fn pb_track(clean: &serde_json::Value) -> pb::TrackInfo {
    pb::TrackInfo {
        id: clean["yt"].as_str().unwrap_or_default().to_owned(),
        title: clean["title"].as_str().unwrap_or_default().to_owned(),
        artist: clean["artists"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default(),
        album: clean["album"].as_str().unwrap_or_default().to_owned(),
        thumbnail: clean["thumb"].as_str().unwrap_or_default().to_owned(),
        duration: clean["durationMs"].as_i64().unwrap_or(0),
        ..Default::default()
    }
}

/// Reinyecta el isrc en la pista actual, la cola o la sugerencia que
/// acaba de entrar por el protobuf (que no lo transporta).
fn preserve_isrc(room: &Arc<Room>, author_id: &str, clean: &serde_json::Value) {
    let Some(isrc) = clean["isrc"].as_str().filter(|v| !v.is_empty()) else {
        return;
    };
    let track_id = clean["yt"].as_str().unwrap_or_default();
    let mut inner = room.inner.write();
    let fix = |record: &Arc<TrackRecord>| -> Arc<TrackRecord> {
        let mut info = record.to_info();
        info.isrc = isrc.to_owned();
        TrackRecord::from_persisted(info)
    };
    if inner
        .state
        .current_track()
        .is_some_and(|t| t.id() == track_id)
    {
        let fixed = fix(inner.state.current_track().unwrap());
        inner.state.set_current_track(Some(fixed));
    }
    if inner
        .state
        .queue()
        .iter()
        .any(|t| t.id() == track_id && t.info().isrc.is_empty())
    {
        let queue: Vec<Arc<TrackRecord>> = inner
            .state
            .queue()
            .tracks()
            .iter()
            .map(|t| {
                if t.id() == track_id && t.info().isrc.is_empty() {
                    fix(t)
                } else {
                    t.clone()
                }
            })
            .collect();
        inner.state.set_queue(QueueRecord::new(queue));
    }
    for suggestion in inner.suggestions.values_mut() {
        if suggestion.from_user_id == author_id
            && suggestion
                .track
                .as_ref()
                .is_some_and(|t| t.id() == track_id)
        {
            suggestion.track = suggestion.track.as_ref().map(&fix);
        }
    }
}

/// Recuerda isrc y artistas originales de un track limpio antes de
/// pasar por el núcleo (sidecars acotados, ronda 23).
fn remember_isrc(room: &Arc<Room>, clean: &serde_json::Value) {
    let Some(id) = clean["yt"].as_str() else {
        return;
    };
    let artists: Vec<String> = clean["artists"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let mut inner = room.inner.write();
    if let Some(ext) = &mut inner.mochy {
        if let Some(isrc) = clean["isrc"].as_str() {
            ext.isrc_by_track.insert(id.to_owned(), isrc.to_owned());
            cap_sidecar(&mut ext.isrc_by_track, id);
        }
        if !artists.is_empty() {
            ext.artists_by_track.insert(id.to_owned(), artists);
            cap_sidecar(&mut ext.artists_by_track, id);
        }
    }
}

/// Inyecta el isrc recordado en un objeto track si le falta.
fn with_isrc(inner: &crate::server::RoomInner, mut track: serde_json::Value) -> serde_json::Value {
    if track.is_object()
        && track.get("isrc").is_none()
        && let Some(id) = track["yt"].as_str()
        && let Some(isrc) = inner.mochy.as_ref().and_then(|e| e.isrc_by_track.get(id))
    {
        track["isrc"] = serde_json::Value::String(isrc.clone());
    }
    track
}

/// Traduce los errores Protobuf del núcleo encolados para este socket a
/// frames `error` JSON visibles. Devuelve `true` si hubo error (la
/// mutación no se aplicó: no disparar barrera ni broadcasts de éxito).
fn drain_core_errors(client: &Arc<Client>, about: &str) -> bool {
    let errors = client.take_core_errors();
    for (code, message) in &errors {
        let mut frame = serde_json::json!({
            "t": "error",
            "code": code,
            "about": about,
        });
        if !message.is_empty() {
            frame["message"] = serde_json::Value::String(message.clone());
        }
        mochy_enqueue_json(client, &frame);
    }
    !errors.is_empty()
}

/// Garantiza la extensión Mochy (sin cupo) para salas nacidas en otro
/// protocolo: asientos/pos/espectadores/barrera necesitan dónde vivir,
/// pero el size de presentación no capa la sala (ronda 20).
fn ensure_mochy_ext(room: &Arc<Room>) {
    let mut inner = room.inner.write();
    if inner.mochy.is_none() {
        let size = (inner.members() as i64).clamp(4, MOCHY_MAX_ROOM_SIZE);
        inner.mochy = Some(MochyRoomExt {
            size,
            seats: vec![None; size as usize],
            ..MochyRoomExt::default()
        });
    }
}

/// Sockets Mochy que reciben broadcasts: miembros + espectadores vivos.
fn mochy_sockets(inner: &crate::server::RoomInner) -> Vec<Arc<Client>> {
    let mut sockets: Vec<Arc<Client>> = inner
        .clients()
        .into_iter()
        .filter(|c| c.is_mochy())
        .collect();
    if let Some(ext) = &inner.mochy {
        for weak in &ext.spectators {
            if let Some(client) = weak.upgrade()
                && client.is_mochy()
                && !client.is_closed()
                && !sockets.iter().any(|c| Arc::ptr_eq(c, &client))
            {
                sockets.push(client);
            }
        }
    }
    sockets
}

/// Posición viva de la sala: la del núcleo, que desde la ronda 23
/// extrapola con la speed fijada por el anfitrión Mochy — la misma
/// línea de tiempo para las tres caras.
fn mochy_live_position(inner: &crate::server::RoomInner, now: i64) -> i64 {
    crate::validation::live_playback_position(&inner.state, now)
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
    // Segundo hello en el mismo socket: visible y sin cerrar la sesión
    // ya establecida (antes cerraba o re-entraba como otro miembro).
    if client.room().is_some() || client.is_mochy_spectator() {
        mochy_error(client, "already_hello", Some("hello"));
        return;
    }
    let spectate = message["spectate"].as_bool().unwrap_or(false);
    // Nombre l2g recortado a 32 como la UI de Mochy (ronda 23).
    let name = sanitize_string(message["name"].as_str().unwrap_or("Guest"), 32);
    let name = if name.is_empty() {
        "Guest".to_owned()
    } else {
        name
    };
    let host_key = message["hostKey"].as_str().unwrap_or_default();
    let member_id = message["memberId"].as_str().unwrap_or_default();
    let password = sanitize_mochy_password(message["password"].as_str().unwrap_or_default());
    // Metadatos de presentación (solo llegan en salas locales del propio
    // Mochy; en remotas el hello no los lleva — se guardan si aparecen).
    // Avatar solo https y handle saneado (ronda 20): lo inválido se
    // descarta por pieza, no se guarda ni se difunde.
    let raw_avatar = sanitize_string(
        message["avatar"].as_str().unwrap_or_default(),
        MAX_TRACK_URL_LENGTH,
    );
    let hello_avatar = if valid_https_url(&raw_avatar) {
        raw_avatar
    } else {
        String::new()
    };
    let hello_handle = sanitize_string(
        message["handle"].as_str().unwrap_or_default(),
        MAX_USERNAME_LENGTH,
    )
    .trim_start_matches('@')
    .chars()
    .filter(|c| !c.is_whitespace() && *c >= ' ')
    .collect::<String>();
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
    // Límite de alias/credencial (ronda 21): con la fuente bloqueada
    // solo entran credenciales válidas (hostKey o memberId revivible);
    // invitado/espectador recibe `rate_limited` visible. Password y
    // hostKey fallidos cuentan como intento fallido de la fuente.
    let host_ok = !host_key.is_empty()
        && room
            .inner
            .read()
            .mochy
            .as_ref()
            .is_some_and(|e| e.host_key == host_key);
    let member_revivable = host_key.is_empty() && !member_id.is_empty() && {
        let inner = room.inner.read();
        inner.disconnected.get(member_id).is_some_and(|session| {
            !session.is_host && inner.state.host_id != member_id && inner.owner_id != member_id
        }) && !inner.clients.contains_key(member_id)
    };
    if server.alias_credential_blocked(&client.source) && !host_ok && !member_revivable {
        mochy_error(client, "rate_limited", Some("hello"));
        client.close(4008, "rate_limited");
        return;
    }
    if !host_key.is_empty() && !host_ok {
        server.alias_credential_failed(&client.source);
    }
    // Password de sala (la extensión lo define; LocalRoom lo exige aquí).
    {
        let inner = room.inner.read();
        if let Some(ext) = &inner.mochy
            && !ext.password.is_empty()
            && ext.password != password.as_str()
        {
            drop(inner);
            server.alias_credential_failed(&client.source);
            mochy_error(client, "bad_password", Some("hello"));
            client.close(4003, "bad_password");
            return;
        }
    }
    ensure_mochy_ext(&room);
    // Meta antes del join: el broadcast de membresía del núcleo durante
    // la aprobación ya debe llevar avatar/handle (ronda 20).
    store_hello_meta(&room, &hello_meta, &client.identity.read().id.clone());
    if spectate {
        // Espectador de verdad (ronda 20): sin asiento ni cupo, pero
        // registrado para recibir members/state/load/start/suggestions;
        // sus frames de control rebotan con error `spectator`.
        client.mark_mochy_spectator(true);
        client.identity.write().room = Arc::downgrade(&room);
        client.identity.write().pending = std::sync::Weak::new();
        {
            let mut inner = room.inner.write();
            if let Some(ext) = &mut inner.mochy {
                ext.spectators
                    .retain(|w| w.upgrade().is_some_and(|c| !c.is_closed()));
                ext.spectators.push(Arc::downgrade(client));
            }
        }
        server.alias_join_succeeded(&client.source, crate::codes::alias_of(&room.code));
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
            if client.room().is_none() {
                // Claim fallido: error visible, no un welcome Host falso
                // con el socket fuera de la sala (ronda 23).
                mochy_error(client, "join_rejected", Some("hello"));
                client.close(4003, "join_rejected");
                return;
            }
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
        if client.pending_room().is_some() {
            approve_mochy_join(server, client, &room).await;
        }
    }
    if client.room().is_none() {
        // Llena o rechazada: el error del núcleo se traduce a JSON
        // visible (`room_full` con el cupo size, ronda 20).
        let errors = client.take_core_errors();
        let code = errors
            .first()
            .map(|(code, _)| code.clone())
            .unwrap_or_else(|| "room_full".to_owned());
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
    store_hello_meta(&room, &hello_meta, &client.identity.read().id);
    server.alias_join_succeeded(&client.source, crate::codes::alias_of(&room.code));
    send_mochy_welcome(server, client, &room, MochyWelcome::Joined);
    broadcast_mochy_members(server, &room);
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

/// Objetos miembro l2g con asiento, avatar/handle y posición — la
/// misma forma en `welcome` y en `members` (antes members perdía
/// avatar/handle, ronda 20).
fn mochy_member_objects(inner: &crate::server::RoomInner) -> Vec<serde_json::Value> {
    inner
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
                if ext.room_based
                    && let Some(seat) = ext
                        .seats
                        .iter()
                        .position(|s| s.as_deref() == Some(u.user_id.as_str()))
                {
                    m["seat"] = serde_json::Value::from(seat as i64);
                }
                if let Some((avatar, handle)) = ext.avatars.get(&u.user_id) {
                    if !avatar.is_empty() {
                        m["avatar"] = serde_json::Value::String(avatar.clone());
                    }
                    if !handle.is_empty() {
                        m["handle"] = serde_json::Value::String(handle.clone());
                    }
                }
                if ext.room_based
                    && let Some(pos) = ext.positions.get(&u.user_id)
                {
                    m["pos"] = serde_json::json!({ "x": pos.x, "z": pos.z, "yaw": pos.yaw });
                }
            }
            m
        })
        .collect()
}

fn mochy_seats_value(inner: &crate::server::RoomInner) -> Vec<serde_json::Value> {
    // Sin roomBased no hay asientos que anunciar (ronda 23).
    inner
        .mochy
        .as_ref()
        .filter(|e| e.room_based)
        .map(|e| {
            e.seats
                .iter()
                .map(|s| match s {
                    Some(id) => serde_json::Value::String(id.clone()),
                    None => serde_json::Value::Null,
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Siguiente pista a precargar: la anunciada por el anfitrión Mochy si
/// sigue vigente o la cabeza de la cola del núcleo (precarga cuando
/// manda otro protocolo, ronda 20).
fn mochy_next_value(inner: &crate::server::RoomInner) -> serde_json::Value {
    if let Some(head) = inner.state.queue().first() {
        return with_isrc(inner, mochy_track_object(inner, Some(head)));
    }
    // Sin cola solo vale el anuncio del anfitrión aún no encolado y
    // que no sea ya la pista actual (ronda 23): antes un vaciado o
    // cambio por otra cara resucitaba un next rancio en welcome.
    let current = inner.state.current_track().map(|t| t.id().to_owned());
    inner
        .mochy
        .as_ref()
        .filter(|e| e.next_from_host)
        .and_then(|e| e.next_track.clone())
        .filter(|next| next["yt"].as_str() != current.as_deref())
        .unwrap_or(serde_json::Value::Null)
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
        let members = mochy_member_objects(&inner);
        let seats = mochy_seats_value(&inner);
        let state = mochy_state_value(&inner, now);
        let next = mochy_next_value(&inner);
        let suggestions: Vec<serde_json::Value> = inner
            .suggestions
            .values()
            .map(|s| {
                serde_json::json!({
                    "id": s.id,
                    "by": s.from_user_id,
                    "byName": s.from_username,
                    "track": with_isrc(&inner, mochy_track_object(&inner, s.track.as_deref())),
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
            next,
            inner.host_only_control(),
        )
    };
    let (alias, size, room_based, members, seats, state, suggestions, next, host_only) = snapshot;
    let you = match kind {
        MochyWelcome::Spectator => serde_json::json!({
            "memberId": serde_json::Value::Null,
            "host": false,
            "spectator": true,
        }),
        MochyWelcome::Host | MochyWelcome::Rejoined | MochyWelcome::Joined => {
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
            "next": next,
            "suggestions": suggestions,
            "hostOnlyControl": host_only,
        },
    });
    mochy_enqueue_json(client, &frame);
}

/// `state` l2g real (ronda 20): rev del núcleo, speed de la sala,
/// waiting de la barrera y posición viva re-anclada a `now` — el `at`
/// obsoleto de otro protocolo hacía retroceder el playhead. Solo si la
/// barrera fijó un arranque futuro el par (positionMs, at) es el del
/// arranque común.
fn mochy_state_value(inner: &crate::server::RoomInner, now: i64) -> serde_json::Value {
    let state = &inner.state;
    let ext = inner.mochy.as_ref();
    let speed = state.speed;
    let waiting = ext.is_some_and(|e| e.barrier_waiting);
    let (position, at) = match ext.and_then(|e| e.start_at) {
        Some(start_at) if state.is_playing && start_at > now => {
            (ext.map_or(state.position, |e| e.barrier_position), start_at)
        }
        // Ancla futura sin barrera (lead común de 350 ms): el par
        // (objetivo, ancla) es la misma línea que ven las otras caras.
        _ if state.is_playing && state.last_update > now => {
            (state.position.max(0), state.last_update)
        }
        _ if state.is_playing => (mochy_live_position(inner, now), now),
        _ => (state.position.max(0), state.last_update),
    };
    serde_json::json!({
        "rev": state.revision as i64,
        "track": state
            .current_track()
            .map(|t| with_isrc(inner, mochy_track_object(inner, Some(t)))),
        "positionMs": position,
        "at": at,
        "playing": state.is_playing,
        "speed": speed,
        "waiting": waiting,
    })
}

/// Un `TrackRecord` del núcleo → objeto `SharedTrack` de Mochy.
fn mochy_track_object(
    inner: &crate::server::RoomInner,
    track: Option<&TrackRecord>,
) -> serde_json::Value {
    match track {
        Some(t) => {
            let info = t.info();
            // Artistas originales del sidecar si el join coincide con
            // el artista del núcleo (ronda 23); si otra cara lo editó,
            // manda el núcleo y se parte por ", " (no por coma suelta:
            // «Earth, Wind & Fire» es un solo artista).
            let artists: Vec<String> = inner
                .mochy
                .as_ref()
                .and_then(|e| e.artists_by_track.get(&info.id))
                .filter(|saved| saved.join(", ") == info.artist)
                .cloned()
                .unwrap_or_else(|| {
                    info.artist
                        .split(", ")
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .collect()
                });
            let mut obj = serde_json::json!({
                "yt": info.id,
                "title": info.title,
                "artists": artists,
            });
            if info.duration > 0 {
                obj["durationMs"] = serde_json::Value::from(info.duration);
            }
            // Carátula y álbum: el `thumb` del SharedTrack de Mochy es la
            // URL que su UI carga como imagen de la pista en reproducción.
            if valid_https_url(&info.thumbnail) {
                obj["thumb"] = serde_json::Value::String(info.thumbnail.clone());
            }
            if !info.album.is_empty() {
                obj["album"] = serde_json::Value::String(info.album.clone());
            }
            if !info.isrc.is_empty() {
                obj["isrc"] = serde_json::Value::String(info.isrc.clone());
            }
            obj
        }
        None => serde_json::Value::Null,
    }
}

/// `ready` — el invitado cargó la pista del `load`. Solo cuenta si su
/// rev es el de la barrera vigente: un ready de una generación vieja no
/// desbloquea la barrera nueva (ronda 20).
async fn mochy_ready(_server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        return;
    };
    let rev = message["rev"].as_i64();
    let id = client.identity.read().id.clone();
    let mut inner = room.inner.write();
    if let Some(ext) = &mut inner.mochy {
        let current = ext.barrier_rev.map(|r| r as i64);
        if rev.is_none() || rev == current {
            ext.pending_ready.remove(&id);
        }
    }
}

/// `seat` — ocupa o libera un asiento de la sala roomBased. Sentarse
/// libera el asiento anterior; el propio asiento es ok (idempotente).
async fn mochy_seat(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("seat"));
        return;
    };
    ensure_mochy_ext(&room);
    let id = client.id();
    match message["index"].as_i64() {
        None => {
            // null → soltar el asiento (también exige roomBased).
            let mut inner = room.inner.write();
            if inner.mochy.as_ref().is_none_or(|e| !e.room_based) {
                mochy_error(client, "not_room_based", Some("seat"));
                return;
            }
            if let Some(ext) = &mut inner.mochy {
                for seat in ext.seats.iter_mut() {
                    if seat.as_deref() == Some(id.as_str()) {
                        *seat = None;
                    }
                }
            }
            drop(inner);
            server.mark_dirty(&room);
            broadcast_mochy_members(server, &room);
        }
        Some(index) => {
            let mut inner = room.inner.write();
            let Some(ext) = &mut inner.mochy else {
                mochy_error(client, "not_room_based", Some("seat"));
                return;
            };
            if !ext.room_based {
                mochy_error(client, "not_room_based", Some("seat"));
                return;
            }
            if index < 0 || index >= ext.seats.len() as i64 {
                mochy_error(client, "bad_seat", Some("seat"));
                return;
            }
            if ext.seats[index as usize]
                .as_deref()
                .is_some_and(|occupant| occupant != id)
            {
                let frame = serde_json::json!({
                    "t": "error",
                    "code": "seat_taken",
                    "about": "seat",
                    "index": index,
                });
                mochy_enqueue_json(client, &frame);
                return;
            }
            for seat in ext.seats.iter_mut() {
                if seat.as_deref() == Some(id.as_str()) {
                    *seat = None;
                }
            }
            ext.seats[index as usize] = Some(id);
            drop(inner);
            server.mark_dirty(&room);
            broadcast_mochy_members(server, &room);
        }
    }
}

/// `pos` — posición espacial: validada, con rate-limit por cliente y
/// retransmitida al resto (espectadores incluidos); queda en
/// members/welcome. Antes caía en error `unknown` en ráfaga.
fn mochy_pos(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("pos"));
        return;
    };
    let source = if message["pos"].is_object() {
        &message["pos"]
    } else {
        message
    };
    let (Some(x), Some(z)) = (source["x"].as_f64(), source["z"].as_f64()) else {
        mochy_error(client, "bad_pos", Some("pos"));
        return;
    };
    let yaw = source["yaw"].as_f64().unwrap_or(0.0);
    if !x.is_finite()
        || !z.is_finite()
        || !yaw.is_finite()
        || x.abs() > 10_000.0
        || z.abs() > 10_000.0
        || yaw.abs() > 1_000_000.0
    {
        mochy_error(client, "bad_pos", Some("pos"));
        return;
    }
    if !client.mochy_pos_allowed(MOCHY_POS_INTERVAL) {
        return;
    }
    ensure_mochy_ext(&room);
    // pos solo en salas roomBased (ronda 23): fuera de ellas ni se
    // guarda ni se retransmite.
    if room
        .inner
        .read()
        .mochy
        .as_ref()
        .is_none_or(|e| !e.room_based)
    {
        mochy_error(client, "not_room_based", Some("pos"));
        return;
    }
    let id = client.id();
    let sockets = {
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy {
            ext.positions.insert(id.clone(), MochyPos { x, z, yaw });
        }
        mochy_sockets(&inner)
    };
    let _ = server;
    let frame = serde_json::json!({
        "t": "pos",
        "id": id,
        "memberId": id,
        "x": x,
        "z": z,
        "yaw": yaw,
    });
    for socket in sockets {
        if !Arc::ptr_eq(&socket, client) {
            mochy_enqueue_json(&socket, &frame);
        }
    }
}

/// `suggest` — sugerencia de pista (nativa en el núcleo), con
/// cleanTrack (album/thumb/isrc conservados) y error visible.
async fn mochy_suggest(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some("suggest"));
        return;
    };
    let Some(clean) = clean_track(&message["track"]) else {
        mochy_error(client, "bad_track", Some("suggest"));
        return;
    };
    remember_isrc(&room, &clean);
    let request = wire::encode_envelope(
        MSG_TYPE_SUGGEST_TRACK,
        pb::SuggestTrackPayload {
            track_info: Some(pb_track(&clean)),
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    if drain_core_errors(client, "suggest") {
        broadcast_mochy_suggestions(server, &room);
        return;
    }
    preserve_isrc(&room, &client.id(), &clean);
    broadcast_mochy_suggestions(server, &room);
}

/// `unsuggest` — solo anfitrión. Sin marca es rechazo/dismiss; con
/// `approved:true` (o frame `approve`) es aprobación: la pista entra
/// en la cola del núcleo y el autor recibe su aviso (ronda 20).
async fn mochy_unsuggest(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    if message["approved"].as_bool().unwrap_or(false) || message["queue"].as_bool().unwrap_or(false)
    {
        mochy_approve(server, client, message).await;
        return;
    }
    mochy_resolve_suggestion(server, client, message, false).await;
}

async fn mochy_approve(server: &Arc<Server>, client: &Arc<Client>, message: &serde_json::Value) {
    mochy_resolve_suggestion(server, client, message, true).await;
}

async fn mochy_resolve_suggestion(
    server: &Arc<Server>,
    client: &Arc<Client>,
    message: &serde_json::Value,
    approve: bool,
) {
    let about = if approve { "approve" } else { "unsuggest" };
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some(about));
        return;
    };
    let id = message["id"].as_str().unwrap_or_default();
    // El autor puede retirar su propia sugerencia con unsuggest
    // pelado (ronda 23); aprobar sigue siendo solo del anfitrión.
    let own_withdraw = !approve
        && room
            .inner
            .read()
            .suggestions
            .get(id)
            .is_some_and(|s| s.from_user_id == client.identity.read().id);
    if !room.inner.read().is_host(client) && !own_withdraw {
        mochy_error(client, "not_host", Some(about));
        return;
    }
    if id.is_empty() {
        mochy_error(client, "missing_suggestion", Some(about));
        return;
    }
    let request = if approve {
        wire::encode_envelope(
            MSG_TYPE_APPROVE_SUGGESTION,
            pb::ApproveSuggestionPayload {
                suggestion_id: id.to_owned(),
            }
            .encode_to_vec(),
            0,
            false,
        )
    } else {
        wire::encode_envelope(
            MSG_TYPE_REJECT_SUGGESTION,
            pb::RejectSuggestionPayload {
                suggestion_id: id.to_owned(),
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )
    };
    server
        .handle_message(client, request, server.now_ms())
        .await;
    drain_core_errors(client, about);
    broadcast_mochy_suggestions(server, &room);
    broadcast_mochy_state(server, &room);
    broadcast_mochy_next(server, &room);
}

/// `leave` — salida limpia del miembro o del espectador.
async fn mochy_leave(server: &Arc<Server>, client: &Arc<Client>) {
    if client.is_mochy_spectator() {
        if let Some(room) = client.room() {
            let mut inner = room.inner.write();
            if let Some(ext) = &mut inner.mochy {
                ext.spectators
                    .retain(|w| w.upgrade().is_some_and(|c| !Arc::ptr_eq(&c, client)));
            }
        }
        client.mark_mochy_spectator(false);
        client.identity.write().room = std::sync::Weak::new();
        client.close(1000, "left");
        return;
    }
    let Some(room) = client.room() else { return };
    // Higiene: asiento/avatar/pos y pendiente de barrera fuera — un
    // invitado que se va no bloquea el arranque del resto.
    let id = client.identity.read().id.clone();
    {
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy {
            ext.forget_member(&id);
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
    drain_core_errors(client, "leave");
}

/// Controles l2g → mensajes nativos del núcleo, con la matriz de
/// democracia de la ronda 19:
/// - Moderación (`transfer`/`kick`/`end`/`settings` y el anuncio
///   `next` de precarga, que no es un skip) siempre solo-anfitrión.
/// - `play`/`state`: el anfitrión siempre; el invitado directo en
///   democracia; en host-only el `play` se sugiere (banner/lista/rechazo
///   según la cara del anfitrión) y el `state` rebota `not_host`.
/// - La barrera `load→ready→start` es solo de la cara Mochy con
///   anfitrión Mochy, corre en tarea aparte con generación y nunca
///   bloquea el socket de quien disparó el play (ronda 20).
async fn mochy_host_control(
    server: &Arc<Server>,
    client: &Arc<Client>,
    message: &serde_json::Value,
) {
    let kind = message["t"].as_str().unwrap_or_default().to_owned();
    let Some(room) = client.room() else {
        mochy_error(client, "not_in_room", Some(&kind));
        return;
    };
    ensure_mochy_ext(&room);
    let (is_host, host_only, face) = {
        let inner = room.inner.read();
        (
            inner.is_host(client),
            inner.host_only_control(),
            inner.host_face(),
        )
    };
    if !is_host {
        match kind.as_str() {
            "play" if host_only => {
                mochy_suggest(server, client, message).await;
                return;
            }
            "play" | "state" if !host_only => {}
            _ => {
                mochy_error(client, "not_host", Some(&kind));
                return;
            }
        }
    }
    match kind.as_str() {
        "play" => mochy_play(server, client, &room, message, face).await,
        "state" => mochy_state_control(server, client, &room, message, face).await,
        "next" => mochy_next(server, client, &room, message).await,
        "settings" => mochy_settings(server, client, &room, message).await,
        "kick" => mochy_kick(server, client, &room, message).await,
        "transfer" => {
            let member_id = message["memberId"].as_str().unwrap_or_default();
            if member_id.is_empty() {
                mochy_error(client, "missing_member", Some("transfer"));
                return;
            }
            let request = wire::encode_envelope(
                MSG_TYPE_TRANSFER_HOST,
                pb::TransferHostPayload {
                    new_host_id: member_id.to_owned(),
                }
                .encode_to_vec(),
                0,
                false,
            );
            server
                .handle_message(client, request, server.now_ms())
                .await;
            if !drain_core_errors(client, "transfer") {
                broadcast_mochy_members(server, &room);
            }
        }
        "end" => mochy_end(server, client, &room).await,
        _ => mochy_error(client, "unknown", Some(&kind)),
    }
}

/// `play` — cambio de pista con posición conservada. Track inválido:
/// error JSON visible y ni núcleo ni barrera se tocan.
async fn mochy_play(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    message: &serde_json::Value,
    face: HostFace,
) {
    let Some(clean) = clean_track(&message["track"]) else {
        mochy_error(client, "bad_track", Some("play"));
        return;
    };
    let position = message["positionMs"].as_i64().unwrap_or(0);
    if position < 0 {
        mochy_error(client, "bad_position", Some("play"));
        return;
    }
    remember_isrc(room, &clean);
    let request = wire::encode_envelope(
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_CHANGE_TRACK.into(),
            track_info: Some(pb_track(&clean)),
            position,
            host_sequence: 0,
            ..Default::default()
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    if drain_core_errors(client, "play") {
        return;
    }
    preserve_isrc(room, &client.id(), &clean);
    // Si la pista que suena era una sugerencia pendiente, queda aprobada
    // (el anfitrión la encoló local y la publica: no duplicar en cola).
    resolve_suggestion_for_track(server, room, clean["yt"].as_str().unwrap_or_default());
    // La siguiente anunciada ya no es esta pista.
    {
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy
            && ext
                .next_track
                .as_ref()
                .is_some_and(|n| n["yt"] == clean["yt"])
        {
            ext.next_track = None;
        }
    }
    broadcast_mochy_state(server, room);
    crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
    broadcast_mochy_next(server, room);
    if face == HostFace::Mochy {
        mochy_start_barrier(server, room, true, client);
    } else {
        // Sin barrera (anfitrión de otro protocolo): a sonar ya.
        mochy_resume_core(server, client, room, position).await;
    }
}

/// PLAY del núcleo tras un cambio sin barrera o un resume directo.
async fn mochy_resume_core(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    position: i64,
) {
    let request = wire::encode_envelope(
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_PLAY.into(),
            position,
            host_sequence: 0,
            ..Default::default()
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    if !drain_core_errors(client, "state") {
        broadcast_mochy_state(server, room);
        crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
    }
}

/// `state` — play/pause/seek + velocidad. El heartbeat periódico del
/// anfitrión (playing, misma pista, posición coherente con la viva) NO
/// se convierte en start ni mueve el rev: solo re-ancla en silencio.
async fn mochy_state_control(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    message: &serde_json::Value,
    face: HostFace,
) {
    let playing = message["playing"].as_bool().unwrap_or(false);
    let position = message["positionMs"].as_i64();
    if position.is_some_and(|p| p < 0) {
        mochy_error(client, "bad_position", Some("state"));
        return;
    }
    // Velocidad: validada; al cambiar, re-anclar la posición viva con la
    // velocidad vieja antes de aplicar la nueva.
    let mut speed_changed = false;
    if let Some(speed) = message["speed"].as_f64() {
        if !speed.is_finite() || !(0.25..=4.0).contains(&speed) {
            mochy_error(client, "bad_speed", Some("state"));
            return;
        }
        // Speed solo del anfitrión (ronda 23): un invitado en
        // democracia controla play/pause, pero la velocidad es ajuste
        // de sala del host (semántica LocalRoom).
        if !room.inner.read().is_host(client) {
            mochy_error(client, "not_host", Some("state"));
            return;
        }
        let now = server.now_ms();
        let mut inner = room.inner.write();
        let old = inner.state.speed;
        if (old - speed).abs() > f64::EPSILON {
            let live = mochy_live_position(&inner, now);
            inner.state.position = live;
            inner.state.last_update = now;
            inner.state.speed = speed;
            if let Some(ext) = &mut inner.mochy {
                ext.speed = speed;
            }
            inner.state.revision = inner.state.revision.wrapping_add(1);
            speed_changed = true;
        }
    }
    if speed_changed {
        server.mark_dirty(room);
    }
    let now = server.now_ms();
    let (was_playing, live, has_track, rev) = {
        let inner = room.inner.read();
        (
            inner.state.is_playing,
            mochy_live_position(&inner, now),
            inner.state.current_track().is_some(),
            inner.state.revision,
        )
    };
    if playing && !has_track {
        mochy_error(client, "no_track", Some("state"));
        return;
    }
    let position = position.unwrap_or(live);
    // Heartbeat: ya sonaba, sigue sonando y la posición es la esperada
    // (o el rev que trae ya es el vigente): nada que aplicar.
    let msg_rev = message["rev"].as_i64();
    if playing && was_playing && ((position - live).abs() <= 2_500 || msg_rev == Some(rev as i64)) {
        if speed_changed {
            broadcast_mochy_state(server, room);
            crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
        }
        return;
    }
    let action = if playing { ACTION_PLAY } else { ACTION_PAUSE };
    let request = wire::encode_envelope(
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
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    if drain_core_errors(client, "state") {
        return;
    }
    if !playing {
        // Pausa: la barrera en curso muere (generación nueva).
        mochy_cancel_barrier(room);
    }
    broadcast_mochy_state(server, room);
    crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
    if playing && face == HostFace::Mochy {
        // Resume con anfitrión Mochy: start directo sin load (la pista
        // ya está cargada en todos), en tarea aparte.
        mochy_start_barrier(server, room, false, client);
    }
}

/// `next` — anuncio de precarga del anfitrión: cleanTrack, guardado,
/// retransmitido y reflejado en la cola del núcleo sin duplicar (si ya
/// es la cabeza de la cola o la actual, no se re-encola; si era una
/// sugerencia pendiente, queda aprobada al entrar en cola).
async fn mochy_next(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    message: &serde_json::Value,
) {
    if message["track"].is_null() {
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy {
            ext.next_track = None;
            ext.next_from_host = false;
        }
        drop(inner);
        server.mark_dirty(room);
        broadcast_mochy_next(server, room);
        return;
    }
    let Some(clean) = clean_track(&message["track"]) else {
        mochy_error(client, "bad_track", Some("next"));
        return;
    };
    let track_id = clean["yt"].as_str().unwrap_or_default().to_owned();
    let (is_current, queue_head) = {
        let inner = room.inner.read();
        (
            inner
                .state
                .current_track()
                .is_some_and(|t| t.id() == track_id),
            inner.state.queue().first().map(|t| t.id().to_owned()),
        )
    };
    remember_isrc(room, &clean);
    {
        let mut inner = room.inner.write();
        if let Some(ext) = &mut inner.mochy {
            ext.next_track = Some(clean.clone());
            // Anuncio del anfitrión; si entra en cola deja de serlo.
            ext.next_from_host = is_current || queue_head.as_deref() != Some(track_id.as_str());
        }
    }
    server.mark_dirty(room);
    if !is_current && queue_head.as_deref() != Some(track_id.as_str()) {
        // Cola del anfitrión Mochy también en el núcleo (ronda 20).
        let request = wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_QUEUE_ADD.into(),
                track_info: Some(pb_track(&clean)),
                insert_next: true,
                host_sequence: 0,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        );
        server
            .handle_message(client, request, server.now_ms())
            .await;
        if drain_core_errors(client, "next") {
            return;
        }
        preserve_isrc(room, &client.id(), &clean);
        {
            let mut inner = room.inner.write();
            if let Some(ext) = &mut inner.mochy {
                ext.next_from_host = false;
            }
        }
        resolve_suggestion_for_track(server, room, &track_id);
        crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
    }
    broadcast_mochy_next(server, room);
}

/// Una sugerencia pendiente de esta pista queda aprobada (entró en cola
/// o suena): se retira de la lista y el autor recibe su aviso.
fn resolve_suggestion_for_track(server: &Arc<Server>, room: &Arc<Room>, track_id: &str) {
    let found = {
        let mut inner = room.inner.write();
        let id = inner
            .suggestions
            .values()
            .find(|s| s.track.as_ref().is_some_and(|t| t.id() == track_id))
            .map(|s| s.id.clone());
        id.and_then(|id| inner.suggestions.remove(&id))
    };
    if let Some(suggestion) = found {
        server.deliver_notice(
            room,
            &suggestion.from_user_id,
            PendingNotice::Approved {
                suggestion_id: suggestion.id,
                track: suggestion.track,
            },
        );
        broadcast_mochy_suggestions(server, room);
    }
}

/// `settings` — size/roomBased/hostOnlyControl/password del anfitrión,
/// aplicados y difundidos con frame `settings` (+ members).
async fn mochy_settings(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    message: &serde_json::Value,
) {
    if let Some(size) = message["size"].as_i64()
        && !(2..=MOCHY_MAX_ROOM_SIZE).contains(&size)
    {
        mochy_error(client, "bad_settings", Some("settings"));
        return;
    }
    let (size, room_based, host_only) = {
        let mut inner = room.inner.write();
        if let Some(enabled) = message["hostOnlyControl"]
            .as_bool()
            .or_else(|| message["hostOnly"].as_bool())
        {
            inner.bc.host_only_control = enabled;
        }
        if let Some(ext) = &mut inner.mochy {
            if let Some(size) = message["size"].as_i64() {
                ext.size = size;
                // Fijar size por settings lo vuelve cupo duro también en
                // salas nacidas en otro protocolo (ronda 20). Reducir
                // por debajo de los miembros no expulsa a nadie: solo
                // bloquea joins hasta bajar del cupo.
                ext.size_cap = true;
                ext.seats.resize(size as usize, None);
            }
            if let Some(room_based) = message["roomBased"].as_bool() {
                ext.room_based = room_based;
                if !room_based {
                    // Apagar el modo limpia asientos y posiciones:
                    // no reaparecen al volver a encenderlo.
                    for seat in ext.seats.iter_mut() {
                        *seat = None;
                    }
                    ext.positions.clear();
                }
            }
            if let Some(password) = message["password"].as_str() {
                ext.password = sanitize_mochy_password(password);
            }
            (ext.size, ext.room_based, inner.host_only_control())
        } else {
            (4, false, inner.host_only_control())
        }
    };
    // Con host-only nuevo, sugerencias pendientes de otra era se
    // resuelven según la cara del anfitrión (ronda 19).
    server.resolve_suggestions_for_bc_host(room);
    server.mark_dirty(room);
    let frame = serde_json::json!({
        "t": "settings",
        "size": size,
        "roomBased": room_based,
        "hostOnlyControl": host_only,
    });
    let sockets = mochy_sockets(&room.inner.read());
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
    broadcast_mochy_members(server, room);
    crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
}

/// `kick` — expulsión con bye+cierre al expulsado Mochy y limpieza de
/// su asiento/avatar/pos; errores del núcleo visibles.
async fn mochy_kick(
    server: &Arc<Server>,
    client: &Arc<Client>,
    room: &Arc<Room>,
    message: &serde_json::Value,
) {
    let member_id = message["memberId"].as_str().unwrap_or_default().to_owned();
    if member_id.is_empty() {
        mochy_error(client, "missing_member", Some("kick"));
        return;
    }
    // El bye+cierre al expulsado Mochy lo emite el núcleo (kick_user).
    let request = wire::encode_envelope(
        MSG_TYPE_KICK_USER,
        pb::KickUserPayload {
            user_id: member_id.clone(),
            ..Default::default()
        }
        .encode_to_vec(),
        0,
        false,
    );
    server
        .handle_message(client, request, server.now_ms())
        .await;
    if drain_core_errors(client, "kick") {
        return;
    }
    broadcast_mochy_members(server, room);
}

/// `end` — termina la sala para TODOS los protocolos (ronda 20): bye
/// traducido a cada cara (Mochy/BitChord JSON, Metrolist kicked),
/// espectadores incluidos, y la sala se borra del registro.
async fn mochy_end(server: &Arc<Server>, _client: &Arc<Client>, room: &Arc<Room>) {
    let (members, spectators, pending) = {
        let inner = room.inner.read();
        let spectators: Vec<Arc<Client>> = inner
            .mochy
            .as_ref()
            .map(|ext| ext.spectators.iter().filter_map(|w| w.upgrade()).collect())
            .unwrap_or_default();
        (
            inner.clients(),
            spectators,
            inner.pending_joins.values().cloned().collect::<Vec<_>>(),
        )
    };
    for socket in members
        .iter()
        .chain(spectators.iter())
        .chain(pending.iter())
    {
        if socket.is_mochy() {
            mochy_enqueue_json(
                socket,
                &serde_json::json!({ "t": "bye", "reason": "ended" }),
            );
        } else if socket.is_bitchord() {
            crate::bitchord_api::bc_enqueue_bye(socket, "ended", "The host ended the party.");
        }
        // Metrolist recibe el kicked del close_room del núcleo.
    }
    server.close_room(room, "ended");
    for socket in members
        .iter()
        .chain(spectators.iter())
        .chain(pending.iter())
    {
        socket.close(1000, "ended");
    }
}

/// Anula una barrera en curso (pausa, cambio cross-protocolo).
pub(crate) fn mochy_cancel_barrier(room: &Arc<Room>) {
    let mut inner = room.inner.write();
    if let Some(ext) = &mut inner.mochy {
        ext.cancel_barrier();
    }
}

/// Abre la barrera de arranque l2g en una tarea aparte (ronda 20): el
/// socket de quien disparó el play sigue procesando pausa/ping durante
/// la espera. `load` a invitados+espectadores → `ready` de los
/// presentes (techo `MOCHY_BARRIER_MS`; una desconexión recalcula sin
/// esperar al techo) → `start` común. Con `fresh_load = false`
/// (resume) no hay load y el start sale enseguida.
fn mochy_start_barrier(
    server: &Arc<Server>,
    room: &Arc<Room>,
    fresh_load: bool,
    trigger: &Arc<Client>,
) {
    let now = server.now_ms();
    let (generation, load_frame, guests, sockets) = {
        let mut inner = room.inner.write();
        let Some(track) = inner.state.current_track().cloned() else {
            return;
        };
        let position = inner.state.position;
        let revision = inner.state.revision;
        let guests: Vec<Arc<Client>> = inner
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
            .collect();
        let sockets = mochy_sockets(&inner);
        let load_track = mochy_track_object(&inner, Some(&track));
        let Some(ext) = &mut inner.mochy else {
            return;
        };
        ext.barrier_gen = ext.barrier_gen.wrapping_add(1);
        let generation = ext.barrier_gen;
        ext.barrier_rev = Some(revision);
        ext.barrier_track_id = track.id().to_owned();
        ext.barrier_position = position;
        ext.start_at = None;
        ext.pending_ready.clear();
        if fresh_load {
            for guest in &guests {
                ext.pending_ready
                    .insert(guest.identity.read().id.clone(), now);
            }
        }
        ext.barrier_waiting = fresh_load && !guests.is_empty();
        let load_frame = fresh_load.then(|| {
            serde_json::json!({
                "t": "load",
                "rev": revision as i64,
                "track": load_track,
                "positionMs": position,
            })
        });
        (generation, load_frame, guests, sockets)
    };
    if let Some(load) = &load_frame {
        // Invitados con asiento y espectadores precargan; el anfitrión
        // y quien disparó ya tienen la pista.
        for socket in &sockets {
            if guests.iter().any(|g| Arc::ptr_eq(g, socket)) || socket.is_mochy_spectator() {
                mochy_enqueue_json(socket, load);
            }
        }
        // State con waiting:true mientras la barrera espera ready.
        broadcast_mochy_state(server, room);
    }
    let server = server.clone();
    let room = room.clone();
    tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(MOCHY_BARRIER_MS);
        loop {
            let (current, waiting) = {
                let inner = room.inner.read();
                match &inner.mochy {
                    Some(ext) if ext.barrier_gen == generation => {
                        // Recalcular presentes: quien se desconectó en
                        // plena barrera no bloquea hasta el techo.
                        let pending = ext
                            .pending_ready
                            .keys()
                            .filter(|id| inner.clients.contains_key(*id))
                            .count();
                        (true, pending > 0)
                    }
                    _ => (false, false),
                }
            };
            if !current {
                return; // generación vieja: pausa/cambio ya mandó
            }
            if !waiting || tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        finish_barrier(&server, &room, generation).await;
    });
}

/// Cierra la barrera de una generación: si sigue vigente y la pista es
/// la misma, fija el arranque común y difunde `start` + state a Mochy,
/// PLAY a Metrolist y state+queue a BitChord. Si una pausa o un cambio
/// cross-protocolo movió la generación, no resucita nada.
async fn finish_barrier(server: &Arc<Server>, room: &Arc<Room>, generation: u64) {
    let (mochy_guests, others) = {
        let inner = room.inner.read();
        let mochy_guests = inner
            .clients()
            .iter()
            .filter(|c| c.is_mochy() && !inner.is_host(c))
            .count();
        let others = inner.clients().iter().filter(|c| !inner.is_host(c)).count();
        (mochy_guests, others)
    };
    // Lead de barrera 700 ms con invitados Mochy; sin ellos pero con
    // invitados de otro protocolo, el lead común de 350 ms (la barrera
    // reemplaza al lead del núcleo, no se suma); solo de verdad, 0.
    let lead = if mochy_guests > 0 {
        MOCHY_START_LEAD_MS
    } else if others > 0 {
        crate::config::PLAYBACK_LEAD_MS
    } else {
        0
    };
    let at_server_ms = server.now_ms() + lead;
    let outcome = {
        let mut inner = room.inner.write();
        let Some(ext) = &mut inner.mochy else {
            return;
        };
        if ext.barrier_gen != generation {
            return;
        }
        let track_id = ext.barrier_track_id.clone();
        let position = ext.barrier_position;
        let track_matches = inner
            .state
            .current_track()
            .is_some_and(|t| t.id() == track_id);
        if !track_matches {
            if let Some(ext) = &mut inner.mochy {
                ext.cancel_barrier();
            }
            return;
        }
        let ext = inner.mochy.as_mut().unwrap();
        ext.pending_ready.clear();
        ext.barrier_waiting = false;
        ext.start_at = Some(at_server_ms);
        inner.state.is_playing = true;
        inner.state.position = position;
        inner.state.last_update = at_server_ms;
        inner.state.revision = inner.state.revision.wrapping_add(1);
        let revision = inner.state.revision;
        let clients = inner.clients();
        let sockets = mochy_sockets(&inner);
        (position, revision, track_id, clients, sockets)
    };
    let (position, revision, track_id, clients, sockets) = outcome;
    server.mark_dirty(room);
    let start = serde_json::json!({
        "t": "start",
        "rev": revision as i64,
        "atServerMs": at_server_ms,
        "positionMs": position,
    });
    for socket in &sockets {
        mochy_enqueue_json(socket, &start);
    }
    // Metrolist: PLAY sincronizado con el mismo ancla.
    crate::playback::broadcast_playback(
        &clients,
        &wire::PlaybackAction {
            action: ACTION_PLAY.into(),
            track_id,
            position,
            server_time: at_server_ms,
            revision,
            ..wire::PlaybackAction::default()
        },
    );
    broadcast_mochy_state(server, room);
    crate::bitchord_api::notify_bc_state_and_queue(room, server.now_ms()).await;
}

/// Difunde el frame `members` a los sockets Mochy (miembros +
/// espectadores) de la sala.
pub(crate) fn broadcast_mochy_members(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_members_at(room, server.now_ms());
}

/// Igual que [broadcast_mochy_members] sin `Arc<Server>` a mano (rutas
/// del núcleo como el broadcast de membresía).
pub(crate) fn broadcast_mochy_members_from_server_time(room: &Arc<Room>) {
    broadcast_mochy_members_at(room, crate::server::wall_ms());
}

fn broadcast_mochy_members_at(room: &Arc<Room>, server_ms: i64) {
    // Snapshot+encolado bajo el read (ronda 26): una mutación no puede
    // colar un estado nuevo entre ambos y dejar este viejo detrás.
    let inner = room.inner.read();
    let (sockets, frame) = {
        let sockets = mochy_sockets(&inner);
        if sockets.is_empty() {
            return;
        }
        let frame = serde_json::json!({
            "t": "members",
            "members": mochy_member_objects(&inner),
            "seats": mochy_seats_value(&inner),
            "size": inner.mochy.as_ref().map_or(4, |e| e.size),
            "roomBased": inner.mochy.as_ref().is_some_and(|e| e.room_based),
            "hostOnlyControl": inner.host_only_control(),
            "server_ms": server_ms,
        });
        (sockets, frame)
    };
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

/// Difunde el frame `suggestions` (lista completa) a los sockets Mochy.
pub(crate) fn broadcast_mochy_suggestions(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_suggestions_from(server.as_ref(), room);
}

/// Variante por referencia plana para llamadores con `&Server`.
pub(crate) fn broadcast_mochy_suggestions_from(server: &Server, room: &Arc<Room>) {
    let inner = room.inner.read();
    let (sockets, frame) = {
        let sockets = mochy_sockets(&inner);
        if sockets.is_empty() {
            return;
        }
        let items: Vec<serde_json::Value> = inner
            .suggestions
            .values()
            .map(|s| {
                serde_json::json!({
                    "id": s.id,
                    "by": s.from_user_id,
                    "byName": s.from_username,
                    "track": with_isrc(&inner, mochy_track_object(&inner, s.track.as_deref())),
                })
            })
            .collect();
        (
            sockets,
            serde_json::json!({
                "t": "suggestions",
                "items": items,
                "server_ms": server.now_ms(),
            }),
        )
    };
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

/// Difunde el frame `state` l2g a los sockets Mochy.
pub(crate) fn broadcast_mochy_state(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_state_from(server.as_ref(), room);
}

/// Variante por referencia plana para llamadores con `&Server` (rutas
/// del núcleo como el notify de playback a invitados Mochy).
pub(crate) fn broadcast_mochy_state_from(server: &Server, room: &Arc<Room>) {
    let now = server.now_ms();
    let inner = room.inner.read();
    let (sockets, frame) = {
        let sockets = mochy_sockets(&inner);
        if sockets.is_empty() {
            return;
        }
        (
            sockets,
            serde_json::json!({
                "t": "state",
                "state": mochy_state_value(&inner, now),
                "server_ms": now,
            }),
        )
    };
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

/// Difunde el frame `next` (precarga) a los sockets Mochy: la cabeza
/// de la cola del núcleo o la anunciada por el anfitrión.
pub(crate) fn broadcast_mochy_next(server: &Arc<Server>, room: &Arc<Room>) {
    broadcast_mochy_next_from(server.as_ref(), room);
}

pub(crate) fn broadcast_mochy_next_from(_server: &Server, room: &Arc<Room>) {
    let inner = room.inner.read();
    let (sockets, frame) = {
        let sockets = mochy_sockets(&inner);
        if sockets.is_empty() {
            return;
        }
        (
            sockets,
            serde_json::json!({
                "t": "next",
                "track": mochy_next_value(&inner),
            }),
        )
    };
    for socket in sockets {
        mochy_enqueue_json(&socket, &frame);
    }
}

// Nota: el bucle del socket (`run_mochy_socket`) y el upgrade HTTP viven
// en `http.rs` junto al resto de upgrades WebSocket del servidor.

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::{UaPolicy, UaTier};

    #[test]
    fn clean_track_valida_isrc_thumb_y_duracion() {
        let clean = clean_track(&serde_json::json!({
            "yt": "dQw4w9WgXcQ",
            "title": "Tema",
            "artists": ["Earth, Wind & Fire"],
            "thumb": "https://",
            "isrc": "us-rc1-23-00001",
        }))
        .unwrap();
        assert!(clean.get("thumb").is_none());
        assert!(clean.get("durationMs").is_none());
        assert_eq!(clean["isrc"], "USRC12300001");
        assert_eq!(clean["artists"][0], "Earth, Wind & Fire");
        assert!(normalize_isrc("corto").is_none());
        assert!(!valid_https_url("https://sinpunto/x"));
        assert!(valid_https_url("https://i.ytimg.com/vi/x/hq.jpg"));
        assert_eq!(sanitize_mochy_password(&"a".repeat(200)).len(), 128);
    }

    #[test]
    fn start_no_se_pierde_con_la_cola_llena() {
        let client = Client::new(
            1,
            "user".into(),
            String::new(),
            Arc::new(UaPolicy::default()),
            UaTier::Allow,
        );
        client.framed.store(true, Ordering::Relaxed);
        client.mark_mochy();
        for i in 0..SEND_QUEUE_CAPACITY {
            assert!(mochy_enqueue_json(
                &client,
                &serde_json::json!({ "t": "pos", "x": i }),
            ));
        }
        // Un pos más se descarta; un start desaloja superseded y entra.
        assert!(!mochy_enqueue_json(
            &client,
            &serde_json::json!({ "t": "pos", "x": 999 }),
        ));
        assert!(mochy_enqueue_json(
            &client,
            &serde_json::json!({ "t": "start", "rev": 7 }),
        ));
        let queue = client.outbound.lock();
        assert!(queue.messages.len() <= SEND_QUEUE_CAPACITY);
        assert!(
            queue
                .messages
                .iter()
                .any(|frame| { String::from_utf8_lossy(frame).contains("\"start\"") })
        );
    }
}
