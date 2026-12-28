use crate::{
    client::{Client, broadcast},
    config::*,
    model::*,
    policy::UaPolicy,
    store::{Store, StoreError},
    validation::{self, ProtocolClock},
    wire::{self, DecodedRequest, pb},
};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};

// Nested locks always follow delivery gate, registry, room state, outbound queue.
pub struct Room {
    pub code: String,
    pub sync_gate: AsyncMutex<()>,
    pub inner: RwLock<RoomInner>,
    pub persist_gen: AtomicU64,
    pub flushed_gen: AtomicU64,
    pub incarnation: u64,
}
#[derive(Default)]
pub struct RoomInner {
    pub host: Option<Arc<Client>>,
    pub clients: HashMap<String, Arc<Client>>,
    pub pending_joins: HashMap<String, Arc<Client>>,
    /// Instante de cada join pendiente, para su TTL (ronda 26).
    pub pending_since: HashMap<String, std::time::Instant>,
    pub suggestions: BTreeMap<String, Suggestion>,
    pub disconnected: BTreeMap<String, Session>,
    pub state: RoomState,
    pub host_disconnected_at: Option<GoTime>,
    pub empty_since: Option<GoTime>,
    pub owner_id: String,
    pub last_host_sequence: u64,
    pub track_revision: u64,
    pub notices: BTreeMap<String, Vec<PendingNotice>>,
    // Extensión BitChord (persistida en redb desde la ronda 21).
    pub bc: crate::bitchord_api::BcRoomExt,
    // Extensión Mochy l2g: presente cuando la sala nació por su REST o un
    // socket Mochy la creó; persiste en redb desde la ronda 21
    // (password/hostKey incluidos, decisión expresa).
    pub mochy: Option<crate::mochy_api::MochyRoomExt>,
}
/// Cara (protocolo) del anfitrión actual de una sala. La matriz de
/// democracia de la ronda 19 depende de ella: cada app anfitriona tiene
/// una vía distinta para recibir sugerencias (banner Metrolist, lista
/// Mochy, ninguna en BitChord) y para aprobar joins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostFace {
    Metrolist,
    BitChord,
    Mochy,
    /// Sin anfitrión conectado (desconectado en gracia o sala sin host):
    /// joins y sugerencias quedan pendientes hasta el failover/reclaim.
    None,
}

impl RoomInner {
    pub fn active(&self, client: &Arc<Client>) -> bool {
        let identity = client.identity.read();
        self.clients
            .get(identity.id.as_str())
            .is_some_and(|c| Arc::ptr_eq(c, client))
    }
    pub fn is_host(&self, client: &Arc<Client>) -> bool {
        self.host.as_ref().is_some_and(|c| Arc::ptr_eq(c, client))
            && self.host_disconnected_at.is_none()
            && self.active(client)
    }
    pub fn clients(&self) -> Vec<Arc<Client>> {
        self.clients.values().cloned().collect()
    }
    /// Flag generalizado «solo el anfitrión controla» (ronda 19). Vive en
    /// la extensión BitChord por historia —su `setHostOnlyControl` es la
    /// única vía nativa de activación—, pero se respeta cross-protocolo
    /// sea quien sea el anfitrión y sobrevive a transferencias/failover.
    /// Por defecto `false`: democracia (el invitado controla directo).
    pub fn host_only_control(&self) -> bool {
        self.bc.host_only_control
    }
    /// `MayControl` generalizado: el anfitrión siempre; un invitado solo
    /// en democracia (`host_only_control == false`).
    pub fn may_control(&self, client: &Arc<Client>) -> bool {
        self.is_host(client) || !self.bc.host_only_control
    }
    /// Cara del anfitrión conectado; `None` si está desconectado/ausente.
    pub fn host_face(&self) -> HostFace {
        if self.host_disconnected_at.is_some() {
            return HostFace::None;
        }
        match &self.host {
            Some(host) if host.is_bitchord() => HostFace::BitChord,
            Some(host) if host.is_mochy() => HostFace::Mochy,
            Some(_) => HostFace::Metrolist,
            None => HostFace::None,
        }
    }
    pub fn members(&self) -> usize {
        self.clients.len() + self.disconnected.len()
    }
    pub fn dead(&self) -> bool {
        self.state.host_id.is_empty() && !self.clients.is_empty() && self.disconnected.is_empty()
    }
}
#[derive(Default)]
pub struct Registry {
    pub rooms: HashMap<String, Arc<Room>>,
    pub clients: HashMap<u64, Arc<Client>>,
    pub sessions: HashMap<String, Session>,
    pub active_tokens: HashMap<String, Arc<Client>>,
    pub user_tokens: HashMap<(String, String), HashSet<String>>,
    pub(crate) room_tokens: HashMap<String, HashSet<String>>,
    pub sources: HashMap<String, usize>,
    pub(crate) room_creates: HashMap<String, (Instant, usize)>,
    /// Fallos de join por alias de 6 dígitos por fuente (ronda 21):
    /// ventana deslizante de 10 min, 3 fallos bloquean el alias.
    pub(crate) alias_failures: HashMap<String, VecDeque<Instant>>,
    pub slots: usize,
}
impl Registry {
    pub(crate) fn index_token(&mut self, code: &str, user: &str, token: &str) {
        self.user_tokens
            .entry((code.into(), user.into()))
            .or_default()
            .insert(token.into());
        self.room_tokens
            .entry(code.into())
            .or_default()
            .insert(token.into());
    }
    pub(crate) fn revoke_user(&mut self, code: &str, user: &str) {
        if let Some(tokens) = self.user_tokens.remove(&(code.into(), user.into())) {
            for token in tokens {
                self.sessions.remove(&token);
                self.active_tokens.remove(&token);
                if let Some(tokens) = self.room_tokens.get_mut(code) {
                    tokens.remove(&token);
                }
            }
        }
        if self.room_tokens.get(code).is_some_and(HashSet::is_empty) {
            self.room_tokens.remove(code);
        }
    }
    pub(crate) fn registered(&self, room: &Arc<Room>) -> bool {
        self.rooms
            .get(&room.code)
            .is_some_and(|current| Arc::ptr_eq(current, room))
    }
}
pub struct Server {
    pub config: Config,
    pub store: Arc<Store>,
    pub registry: RwLock<Registry>,
    pub policy: RwLock<Arc<UaPolicy>>,
    pub clock: ProtocolClock,
    pub started: Instant,
    pub shutting_down: AtomicBool,
    pub stopped: Notify,
    pub(crate) workers_stopped: AtomicBool,
    pub(crate) dirty_rooms: Mutex<HashSet<String>>,
    pub(crate) dirty_count: AtomicUsize,
    pub(crate) removed_rooms: Mutex<Vec<RoomTombstone>>,
    pub(crate) removed_count: AtomicUsize,
    next_id: AtomicU64,
    flush_gate: AsyncMutex<()>,
    flushed_queues: Mutex<HashMap<u64, std::sync::Weak<QueueRecord>>>,
    last_flush: AtomicI64,
    pub clients_changed: Notify,
    /// Presence BitChord (`/api/presence`, ronda 25): instalaciones
    /// vistas por plataforma; efímero, como el Go.
    pub presence: Mutex<crate::bitchord_api::PresenceTracker>,
    /// Peticiones HTTP planas en curso (global, por fuente), ronda 26.
    pub http_inflight: Mutex<(usize, HashMap<String, usize>)>,
}
#[derive(Debug)]
pub struct AppError {
    pub code: &'static str,
    pub message: String,
}
impl AppError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}
pub type AppResult<T = ()> = Result<T, AppError>;
pub(crate) fn error(code: &'static str, message: impl Into<String>) -> AppError {
    AppError::new(code, message)
}
pub struct RequestContext {
    pub request_id: u64,
    pub replied: bool,
}
impl RequestContext {
    pub fn reply(&mut self, client: &Client, kind: &str, payload: impl AsRef<[u8]>) {
        self.replied = true;
        client.send_payload(kind, payload, self.request_id);
    }
    pub fn reply_pb<M: Message>(&mut self, client: &Client, kind: &str, payload: &M) {
        self.reply(client, kind, payload.encode_to_vec());
    }
}
pub(crate) fn decode<M: Message + Default>(
    request: &DecodedRequest,
    message: &'static str,
) -> AppResult<M> {
    request
        .decode_payload()
        .map_err(|_| error("invalid_payload", message))
}

impl Server {
    pub fn new(config: Config, store: Arc<Store>, policy: UaPolicy) -> Arc<Self> {
        Arc::new(Self {
            config,
            store,
            registry: RwLock::default(),
            policy: RwLock::new(Arc::new(policy)),
            clock: ProtocolClock::new(),
            started: Instant::now(),
            shutting_down: AtomicBool::new(false),
            stopped: Notify::new(),
            workers_stopped: AtomicBool::new(false),
            dirty_rooms: Mutex::default(),
            dirty_count: AtomicUsize::new(0),
            removed_rooms: Mutex::default(),
            removed_count: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            flush_gate: AsyncMutex::new(()),
            flushed_queues: Mutex::default(),
            last_flush: AtomicI64::new(wall_ms()),
            clients_changed: Notify::new(),
            presence: Mutex::default(),
            http_inflight: Mutex::default(),
        })
    }
    pub fn now_ms(&self) -> i64 {
        self.clock.server_now_ms()
    }
    pub fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
    pub fn new_room(&self, code: String, inner: RoomInner) -> Arc<Room> {
        Arc::new(Room {
            code,
            inner: RwLock::new(inner),
            sync_gate: AsyncMutex::new(()),
            persist_gen: AtomicU64::new(1),
            flushed_gen: AtomicU64::new(0),
            incarnation: self.next_id(),
        })
    }
    pub fn new_client(&self, source: String, ua: &str) -> Arc<Client> {
        let policy = self.policy.read().clone();
        let tier = policy.resolve(ua);
        Client::new(self.next_id(), generate_id("user"), source, policy, tier)
    }
    pub fn mark_dirty(&self, room: &Room) {
        room.persist_gen.fetch_add(1, Ordering::Release);
        let mut dirty = self.dirty_rooms.lock();
        if !dirty.contains(&room.code) {
            dirty.insert(room.code.clone());
            self.dirty_count.fetch_add(1, Ordering::Release);
        }
    }
    /// ¿La entrada normalizada es un intento por alias de 6 (directo o
    /// con relleno «00» sin sala exacta de 8)? El código completo de 8
    /// nunca cuenta ni se bloquea (ronda 21).
    fn is_alias_attempt(registry: &Registry, normalized: &str) -> bool {
        crate::codes::is_valid_code(normalized)
            && (normalized.len() == crate::codes::ALIAS_LENGTH
                || (normalized.len() == crate::codes::CODE_LENGTH
                    && normalized.ends_with(crate::codes::PADDING_DIGITS)
                    && !registry.rooms.contains_key(normalized)))
    }
    fn prune_alias_failures(registry: &mut Registry, source: &str, now: Instant) {
        if let Some(failures) = registry.alias_failures.get_mut(source) {
            while failures
                .front()
                .is_some_and(|at| now.duration_since(*at) >= ALIAS_JOIN_WINDOW)
            {
                failures.pop_front();
            }
            if failures.is_empty() {
                registry.alias_failures.remove(source);
            }
        }
    }
    /// ¿Esta fuente ya agotó sus intentos por alias? Sin fuente (clientes
    /// internos) no se limita: la fuente real llega por HTTP/WS.
    pub(crate) fn alias_join_blocked(&self, source: &str, normalized: &str) -> bool {
        if source.is_empty() {
            return false;
        }
        let mut registry = self.registry.write();
        if !Self::is_alias_attempt(&registry, normalized) {
            return false;
        }
        Self::prune_alias_failures(&mut registry, source, Instant::now());
        registry
            .alias_failures
            .get(source)
            .is_some_and(|f| f.len() >= ALIAS_JOIN_MAX_FAILURES)
    }
    /// Bloqueo por credencial de sala (password/hostKey Mochy fallidos):
    /// comparte contador con los fallos de alias de la fuente.
    pub(crate) fn alias_credential_blocked(&self, source: &str) -> bool {
        if source.is_empty() {
            return false;
        }
        let mut registry = self.registry.write();
        Self::prune_alias_failures(&mut registry, source, Instant::now());
        registry
            .alias_failures
            .get(source)
            .is_some_and(|f| f.len() >= ALIAS_JOIN_MAX_FAILURES)
    }
    pub(crate) fn alias_join_failed(&self, source: &str, normalized: &str) {
        if source.is_empty() {
            return;
        }
        let mut registry = self.registry.write();
        if Self::is_alias_attempt(&registry, normalized) {
            Self::record_alias_failure(&mut registry, source);
        }
    }
    pub(crate) fn alias_credential_failed(&self, source: &str) {
        if source.is_empty() {
            return;
        }
        let mut registry = self.registry.write();
        Self::record_alias_failure(&mut registry, source);
    }
    fn record_alias_failure(registry: &mut Registry, source: &str) {
        let now = Instant::now();
        Self::prune_alias_failures(registry, source, now);
        // Cota de memoria: fuentes nuevas con el mapa lleno expulsan la
        // entrada cuyo fallo más reciente es el más viejo.
        if !registry.alias_failures.contains_key(source) && registry.alias_failures.len() >= 10_000
        {
            registry.alias_failures.retain(|_, f| {
                f.back()
                    .is_some_and(|at| now.duration_since(*at) < ALIAS_JOIN_WINDOW)
            });
            if registry.alias_failures.len() >= 10_000
                && let Some(oldest) = registry
                    .alias_failures
                    .iter()
                    .min_by_key(|(_, f)| f.back().copied())
                    .map(|(k, _)| k.clone())
            {
                registry.alias_failures.remove(&oldest);
            }
        }
        let failures = registry
            .alias_failures
            .entry(source.to_owned())
            .or_default();
        // Los intentos ya bloqueados no se registran: no extienden la ventana.
        if failures.len() < ALIAS_JOIN_MAX_FAILURES {
            failures.push_back(now);
        }
    }
    /// Un acierto por alias resetea el contador de la fuente. El código
    /// completo no resetea (conocer una sala no da crédito para probar
    /// alias de otras).
    pub(crate) fn alias_join_succeeded(&self, source: &str, normalized: &str) {
        if source.is_empty() {
            return;
        }
        let mut registry = self.registry.write();
        if Self::is_alias_attempt(&registry, normalized) {
            registry.alias_failures.remove(source);
        }
    }
    pub(crate) fn mark_removed(&self, room: &Room) {
        self.flushed_queues.lock().remove(&room.incarnation);
        let mut removed = self.removed_rooms.lock();
        removed.push(RoomTombstone {
            code: room.code.clone(),
            incarnation: room.incarnation,
        });
        self.removed_count.fetch_add(1, Ordering::Release);
    }
    pub async fn handle_message(&self, client: &Arc<Client>, bytes: Bytes, received_at: i64) {
        let request = match wire::decode_request(bytes) {
            Ok(request) => request,
            Err(failure) => {
                let (code, message) = if matches!(failure, wire::CodecError::MessageTooLarge { .. })
                {
                    (
                        "message_too_large",
                        "Message exceeds 2097152 bytes after decompression",
                    )
                } else {
                    ("invalid_message", "Invalid message format")
                };
                client.send(
                    MSG_TYPE_ERROR,
                    &pb::ErrorPayload {
                        code: code.into(),
                        message: message.into(),
                    },
                    failure.request_id(),
                );
                return;
            }
        };
        let mut context = RequestContext {
            request_id: request.request_id,
            replied: false,
        };
        let result = match request.msg_type.as_str() {
            "" => Err(error("invalid_message", "Message type is required")),
            MSG_TYPE_CREATE_ROOM => self.create_room(client, &request, &mut context).await,
            MSG_TYPE_JOIN_ROOM => self.join_room(client, &request).await,
            MSG_TYPE_LEAVE_ROOM => {
                self.leave_room(client).await;
                Ok(())
            }
            MSG_TYPE_APPROVE_JOIN => self.approve_join(client, &request).await,
            MSG_TYPE_REJECT_JOIN => self.reject_join(client, &request).await,
            MSG_TYPE_PLAYBACK_ACTION => self.playback_action(client, &request).await,
            MSG_TYPE_BUFFER_READY => self.buffer_ready(client, &request, &mut context).await,
            MSG_TYPE_KICK_USER => self.kick_user(client, &request).await,
            MSG_TYPE_TRANSFER_HOST => self.transfer_host(client, &request).await,
            MSG_TYPE_PING => self.ping(client, &request, received_at, &mut context).await,
            MSG_TYPE_REQUEST_SYNC => self.request_sync(client, &mut context).await,
            MSG_TYPE_RECONNECT => self.reconnect(client, &request, &mut context).await,
            MSG_TYPE_SUGGEST_TRACK => self.suggest_track(client, &request, &mut context).await,
            MSG_TYPE_APPROVE_SUGGESTION => self.approve_suggestion(client, &request).await,
            MSG_TYPE_REJECT_SUGGESTION => self.reject_suggestion(client, &request).await,
            MSG_TYPE_CLIENT_CAPABILITIES => self.capabilities(client, &request, &mut context),
            other => Err(error(
                "unknown_message_type",
                format!("Unknown message type: {other}"),
            )),
        };
        if let Err(failure) = result {
            context.reply_pb(
                client,
                MSG_TYPE_ERROR,
                &pb::ErrorPayload {
                    code: failure.code.into(),
                    message: failure.message,
                },
            );
        }
        if context.request_id != 0
            && !context.replied
            && client.has_feature(FeatureFlags::REQUEST_ID)
        {
            context.reply(client, MSG_TYPE_ACK, []);
        }
    }
    fn capabilities(
        &self,
        client: &Client,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p = request
            .decode_client_capabilities()
            .map_err(|_| error("invalid_payload", "Invalid client capabilities payload"))?;
        if !p.supports_protobuf {
            return Err(error("unsupported_client", "Protobuf support is required"));
        }
        let (flags, features) = negotiate_features(&p.features);
        {
            let mut identity = client.identity.write();
            if identity.affiliation_started {
                return Err(error(
                    "capabilities_too_late",
                    "Client capabilities must be sent before joining a room",
                ));
            }
            if identity.capabilities_set {
                return Err(error(
                    "capabilities_already_set",
                    "Client capabilities have already been configured",
                ));
            }
            identity.capabilities_set = true;
            client.configure(p.supports_compression, flags);
        }
        context.reply_pb(
            client,
            MSG_TYPE_SERVER_CAPABILITIES,
            &pb::ServerCapabilities {
                supports_protobuf: true,
                supports_compression: true,
                server_version: SERVER_VERSION.into(),
                features,
                can_host: client.tier == crate::policy::UaTier::Allow,
            },
        );
        Ok(())
    }
    pub fn snapshot_clients(&self) -> Vec<Arc<Client>> {
        self.registry.read().clients.values().cloned().collect()
    }
    pub fn stop_workers(&self) {
        self.workers_stopped.store(true, Ordering::Release);
        self.stopped.notify_waiters();
    }
    pub fn announce_restart(&self) {
        {
            let _registry = self.registry.write();
            self.shutting_down.store(true, Ordering::Release);
        }
        let clients = self
            .snapshot_clients()
            .into_iter()
            .filter(|c| c.has_feature(FeatureFlags::SERVER_RESTARTING))
            .collect::<Vec<_>>();
        broadcast(
            &clients,
            MSG_TYPE_SERVER_RESTARTING,
            &pb::ServerRestartingPayload {
                eta_ms: RESTART_ETA.as_millis() as i64,
                reason: SERVER_RESTARTING_MESSAGE.into(),
            },
        );
    }
    pub async fn drain_clients(&self) {
        for client in self.snapshot_clients() {
            client.close(1012, RESTART_CLOSE_REASON);
        }
        let wait = async {
            loop {
                let changed = self.clients_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.registry.read().clients.is_empty() {
                    break;
                }
                changed.await;
            }
        };
        if tokio::time::timeout(CLIENT_DRAIN_TIMEOUT, wait)
            .await
            .is_err()
        {
            for client in self.snapshot_clients() {
                client.hard_close();
            }
            let wait = async {
                loop {
                    let changed = self.clients_changed.notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    if self.registry.read().clients.is_empty() {
                        break;
                    }
                    changed.await;
                }
            };
            if tokio::time::timeout(FORCED_DISCONNECT_TIMEOUT, wait)
                .await
                .is_err()
            {
                tracing::warn!("Read pumps did not finish before shutdown");
            }
        }
    }
}
/// Reloj de protocolo monotónico anclado a pared al arrancar: los
/// saltos NTP posteriores no expiran sesiones ni disparan failover
/// (antes `wall_ms` leía el reloj de pared en cada llamada).
pub fn wall_ms() -> i64 {
    crate::validation::server_now_ms()
}
/// Id opaco impredecible (ronda 22): 128 bits aleatorios en hex. Antes
/// era timestamp en nanosegundos + 13 bits: filtraba el instante de
/// creación, era adivinable en ventana corta y una colisión de
/// sugerencia sobrescribía la existente. Los ids son públicos
/// (members/welcome), no credenciales, pero la colisión sí era un
/// fallo de corrección.
pub fn generate_id(prefix: &str) -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("OS randomness unavailable");
    const HEX: &[u8] = b"0123456789abcdef";
    let mut id = String::with_capacity(prefix.len() + 33);
    id.push_str(prefix);
    id.push('_');
    for b in bytes {
        id.push(HEX[(b >> 4) as usize] as char);
        id.push(HEX[(b & 15) as usize] as char);
    }
    id
}
pub fn generate_token() -> String {
    let mut bytes = [0; SESSION_TOKEN_BYTES];
    getrandom::fill(&mut bytes).expect("OS randomness unavailable");
    const HEX: &[u8] = b"0123456789abcdef";
    let mut token = String::with_capacity(64);
    for b in bytes {
        token.push(HEX[(b >> 4) as usize] as char);
        token.push(HEX[(b & 15) as usize] as char);
    }
    token
}
pub fn generate_room_code() -> String {
    // Unificado con BitChord: 6 caracteres del alfabeto común sin O/I/L,
    // de modo que cualquier sala creada aquí sea válida en ambos clientes.
    crate::codes::generate_code()
}

struct PersistenceSnapshot {
    room: Arc<Room>,
    generation: u64,
    queue_changed: bool,
    state: RoomState,
    owner_id: String,
    track_revision: u64,
    disconnected: BTreeMap<String, Session>,
    host_disconnected_at: Option<GoTime>,
    suggestions: Vec<Suggestion>,
    notices: BTreeMap<String, Vec<PendingNotice>>,
    sessions: Vec<PersistentSession>,
    bc: crate::bitchord_api::BcRoomExt,
    mochy: Option<crate::mochy_api::MochyRoomExt>,
}
impl PersistenceSnapshot {
    fn record(self) -> PersistentRoomRecord {
        let mut state = PersistentRoomState::into_metadata(self.state);
        for user in &mut state.users {
            user.is_connected = false;
        }
        let mut disconnected = self.disconnected;
        for session in &self.sessions {
            disconnected
                .entry(session.user_id.clone())
                .or_insert_with(|| Session {
                    user_id: session.user_id.clone(),
                    username: session.username.clone(),
                    room_code: session.room_code.clone(),
                    is_host: session.is_host,
                    disconnect_at: session.disconnect_at,
                    face: session.face.clone(),
                    claimed: false,
                });
        }
        let pending_notices = self
            .notices
            .into_iter()
            .map(|(id, notices)| {
                (
                    id,
                    notices
                        .into_iter()
                        .map(|notice| match notice {
                            PendingNotice::Approved {
                                suggestion_id,
                                track,
                            } => PersistentNotice {
                                msg_type: MSG_TYPE_SUGGESTION_APPROVED.into(),
                                suggestion_id,
                                track: track.as_ref().map(|t| t.to_info()),
                                reason: String::new(),
                            },
                            PendingNotice::Rejected {
                                suggestion_id,
                                reason,
                            } => PersistentNotice {
                                msg_type: MSG_TYPE_SUGGESTION_REJECTED.into(),
                                suggestion_id,
                                track: None,
                                reason,
                            },
                        })
                        .collect(),
                )
            })
            .collect();
        let mut sessions = self.sessions;
        sessions.sort_by(|a, b| a.token.cmp(&b.token));
        PersistentRoomRecord {
            room: PersistentRoom {
                code: self.room.code.clone(),
                host_id: state.host_id.clone(),
                owner_id: self.owner_id,
                track_revision: self.track_revision,
                state: Some(state),
                disconnected_users: disconnected
                    .into_iter()
                    .map(|(id, session)| (id, Some(session)))
                    .collect(),
                pending_suggestions: self
                    .suggestions
                    .into_iter()
                    .map(|s| PersistentSuggestion {
                        id: s.id,
                        from_user_id: s.from_user_id,
                        from_username: s.from_username,
                        track: s.track.as_ref().map(|t| t.to_info()),
                    })
                    .collect(),
                host_disconnected_at: self.host_disconnected_at,
                pending_notices,
                extensions: Some(PersistentRoomExtensions {
                    version: 1,
                    bc: Some(PersistentBcExt {
                        max_members: self.bc.max_members,
                        host_only_control: self.bc.host_only_control,
                        autoplay_enabled: self.bc.autoplay_enabled,
                        queue_seq: self.bc.queue_seq,
                        last_activity_ms: self.bc.last_activity_ms,
                        played_ids: self.bc.played_ids.iter().cloned().collect(),
                        members_meta: self
                            .bc
                            .members_meta
                            .into_iter()
                            .map(|(id, m)| {
                                (
                                    id,
                                    PersistentBcMember {
                                        member_id: m.member_id,
                                        avatar_url: m.avatar_url,
                                        display_name: m.display_name,
                                        device_id: m.device_id,
                                        joined_at_ms: m.joined_at_ms,
                                        last_seen_ms: m.last_seen_ms,
                                    },
                                )
                            })
                            .collect(),
                        created_at_ms: self.bc.created_at_ms,
                        updated_by: self.bc.updated_by,
                        started_by: self.bc.started_by,
                        started_by_name: self.bc.started_by_name,
                    }),
                    mochy: self.mochy.map(|ext| PersistentMochyExt {
                        size: ext.size,
                        size_cap: ext.size_cap,
                        room_based: ext.room_based,
                        password: ext.password,
                        host_key: ext.host_key,
                        seats: ext.seats,
                        next_track: ext.next_track,
                        isrc_by_track: ext.isrc_by_track.into_iter().collect(),
                        artists_by_track: ext.artists_by_track.into_iter().collect(),
                        next_from_host: ext.next_from_host,
                        speed: ext.speed,
                    }),
                }),
            },
            sessions,
        }
    }
}
impl Server {
    pub async fn save_state(self: &Arc<Self>) -> Result<(), StoreError> {
        self.flush_state(true).await
    }
    pub async fn flush_state(self: &Arc<Self>, force: bool) -> Result<(), StoreError> {
        let due = || {
            force
                || self.dirty_count.load(Ordering::Acquire) != 0
                || self.removed_count.load(Ordering::Acquire) != 0
                || wall_ms().saturating_sub(self.last_flush.load(Ordering::Relaxed))
                    >= FLUSH_HEARTBEAT.as_millis() as i64
        };
        if !due() {
            return Ok(());
        }
        let _flush = self.flush_gate.lock().await;
        if !due() {
            return Ok(());
        }
        let dirty = self.dirty_rooms.lock().iter().cloned().collect::<Vec<_>>();
        let tombstones = self.removed_rooms.lock().clone();
        let (snapshots, removed) = {
            let registry = self.registry.read();
            let removed = tombstones
                .iter()
                .filter(|t| !registry.rooms.contains_key(&t.code))
                .map(|t| t.code.clone())
                .collect::<Vec<_>>();
            let snapshots = dirty
                .iter()
                .filter_map(|code| {
                    let room = registry.rooms.get(code)?;
                    let inner = room.inner.read();
                    let mut sessions = Vec::new();
                    if let Some(tokens) = registry.room_tokens.get(code) {
                        for token in tokens {
                            if let Some(session) = registry.sessions.get(token) {
                                sessions.push(PersistentSession {
                                    token: token.clone(),
                                    user_id: session.user_id.clone(),
                                    username: session.username.clone(),
                                    room_code: session.room_code.clone(),
                                    is_host: session.is_host,
                                    disconnect_at: session.disconnect_at,
                                    face: session.face.clone(),
                                });
                            } else if let Some(client) = registry.active_tokens.get(token) {
                                let identity = client.identity.read();
                                sessions.push(PersistentSession {
                                    token: token.clone(),
                                    user_id: identity.id.clone(),
                                    username: identity.username.clone(),
                                    room_code: code.clone(),
                                    is_host: inner.state.host_id == identity.id,
                                    disconnect_at: GoTime::default(),
                                    face: client.session_face().to_owned(),
                                });
                            }
                        }
                    }
                    Some(PersistenceSnapshot {
                        room: room.clone(),
                        generation: room.persist_gen.load(Ordering::Acquire),
                        queue_changed: self
                            .flushed_queues
                            .lock()
                            .get(&room.incarnation)
                            .is_none_or(|queue| {
                                !queue.ptr_eq(&Arc::downgrade(inner.state.queue()))
                            }),
                        state: inner.state.clone(),
                        owner_id: inner.owner_id.clone(),
                        track_revision: inner.track_revision,
                        disconnected: inner.disconnected.clone(),
                        host_disconnected_at: inner.host_disconnected_at,
                        suggestions: inner.suggestions.values().cloned().collect(),
                        notices: inner.notices.clone(),
                        sessions,
                        bc: inner.bc.clone(),
                        mochy: inner.mochy.clone(),
                    })
                })
                .collect::<Vec<_>>();
            (snapshots, removed)
        };
        let acknowledged = snapshots
            .iter()
            .map(|s| (s.room.clone(), s.generation, s.state.queue().clone()))
            .collect::<Vec<_>>();
        let now = wall_ms();
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let mut queues = Vec::new();
            let changed = snapshots
                .into_iter()
                .map(|snapshot| {
                    if snapshot.queue_changed {
                        queues.push((
                            snapshot.room.code.clone(),
                            wire::encode_envelope(
                                "",
                                snapshot.state.queue().encode_repeated(5),
                                0,
                                true,
                            )
                            .to_vec(),
                        ));
                    }
                    let code = snapshot.room.code.clone();
                    crate::persistence::encode(snapshot.record()).map(|bytes| (code, bytes))
                })
                .collect::<Result<Vec<_>, _>>()?;
            store.flush_room_parts(changed, removed, now, queues)
        })
        .await
        .map_err(|e| StoreError(format!("state flush worker failed: {e}")))??;
        self.last_flush.store(now, Ordering::Relaxed);
        {
            let registry = self.registry.read();
            let mut dirty = self.dirty_rooms.lock();
            for (room, generation, queue) in acknowledged {
                if registry.registered(&room) {
                    self.flushed_queues
                        .lock()
                        .insert(room.incarnation, Arc::downgrade(&queue));
                    if room.persist_gen.load(Ordering::Acquire) == generation {
                        room.flushed_gen.store(generation, Ordering::Release);
                        dirty.remove(&room.code);
                    }
                }
            }
            dirty.retain(|code| registry.rooms.contains_key(code));
            self.dirty_count.store(dirty.len(), Ordering::Release);
        }
        {
            let mut removed = self.removed_rooms.lock();
            removed.retain(|t| !tombstones.contains(t));
            self.removed_count.store(removed.len(), Ordering::Release);
        }
        Ok(())
    }
    pub async fn load_state(self: &Arc<Self>) -> Result<(), StoreError> {
        let store = self.store.clone();
        let loaded = tokio::task::spawn_blocking(move || store.load_state())
            .await
            .map_err(|e| StoreError(e.to_string()))??;
        // Parse every source before changing live state or consuming migration data.
        let mut records = loaded
            .rooms
            .into_iter()
            .map(|(code, bytes)| {
                decode_persisted::<Option<PersistentRoomRecord>>(&bytes)
                    .map(|r| (code, r.unwrap_or_default()))
                    .map_err(|e| StoreError(format!("invalid room record: {e}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let file_path = std::path::Path::new(STATE_FILE);
        let mut legacy_bytes = loaded.legacy_state.clone().filter(|b| !b.is_empty());
        let file_exists = file_path
            .try_exists()
            .map_err(|e| StoreError(e.to_string()))?;
        if legacy_bytes.is_none() && file_exists {
            let metadata = std::fs::metadata(file_path).map_err(|e| StoreError(e.to_string()))?;
            if metadata.len() > MAX_STATE_FILE_SIZE as u64 {
                return Err(StoreError("legacy state file is too large".into()));
            }
            use std::io::Read;
            let mut bytes = Vec::new();
            std::fs::File::open(file_path)
                .map_err(|e| StoreError(e.to_string()))?
                .take(MAX_STATE_FILE_SIZE as u64 + 1)
                .read_to_end(&mut bytes)
                .map_err(|e| StoreError(e.to_string()))?;
            if bytes.len() > MAX_STATE_FILE_SIZE {
                return Err(StoreError("legacy state file is too large".into()));
            }
            legacy_bytes = Some(bytes);
        }
        let legacy = legacy_bytes
            .as_ref()
            .map(|bytes| crate::migrate::parse_legacy_state(bytes))
            .transpose()?;
        let using_legacy = records.is_empty() && legacy.is_some();
        let mut stopped_at = if loaded.flushed_at_ms == 0 {
            GoTime::default()
        } else {
            GoTime::from_unix_ms(loaded.flushed_at_ms)
                .map_err(|e| StoreError(format!("invalid flush time: {e}")))?
        };
        if using_legacy && let Some(legacy) = legacy {
            stopped_at = legacy.server_shutdown_time;
            let mut sessions: HashMap<String, Vec<PersistentSession>> = HashMap::new();
            for session in legacy.sessions {
                sessions
                    .entry(session.room_code.clone())
                    .or_default()
                    .push(session);
            }
            records = legacy
                .rooms
                .into_iter()
                .map(|room| {
                    let code = room.code.clone();
                    let sessions = sessions.remove(&code).unwrap_or_default();
                    (code, PersistentRoomRecord { room, sessions })
                })
                .collect();
        }
        let now = GoTime::now();
        if stopped_at.is_zero() {
            stopped_at = now;
        }
        let offline = (now.0 - stopped_at.0).max(time::Duration::ZERO);
        let shift = |at: GoTime| -> Result<GoTime, StoreError> {
            let at = if at.is_zero() { stopped_at } else { at };
            at.0.checked_add(offline)
                .map(GoTime)
                .ok_or_else(|| StoreError("invalid restored session time".into()))
        };
        let mut restored = Registry::default();
        let mut skipped = Vec::new();
        for (code, record) in records {
            let PersistentRoomRecord {
                room: saved,
                sessions,
            } = record;
            let Some(mut state) = saved.state else {
                skipped.push(code);
                continue;
            };
            let mut tracks = validation::sanitize_queue(state.queue.drain(..));
            let mut bytes = validation::queue_wire_size(&tracks);
            while bytes > MAX_QUEUE_BYTES {
                bytes -= tracks.pop().unwrap().wire_cost();
            }
            let queue = QueueRecord::new(tracks);
            state.queue.clear();
            let mut state = RoomState::from(state);
            state.set_queue(queue);
            for user in &mut state.users {
                user.is_connected = false;
            }
            let mut disconnected = BTreeMap::new();
            for (id, session) in saved.disconnected_users {
                if let Some(mut session) = session {
                    session.disconnect_at = shift(session.disconnect_at)?;
                    session.claimed = false;
                    disconnected.insert(id, session);
                }
            }
            let has_sessions = !sessions.is_empty();
            let mut token_users = HashSet::new();
            for saved_session in sessions {
                if saved_session.token.is_empty() {
                    continue;
                }
                let session = Session {
                    user_id: saved_session.user_id.clone(),
                    username: saved_session.username,
                    room_code: saved_session.room_code,
                    is_host: saved_session.is_host,
                    disconnect_at: shift(saved_session.disconnect_at)?,
                    face: saved_session.face,
                    claimed: false,
                };
                token_users.insert(saved_session.user_id.clone());
                restored.index_token(&session.room_code, &session.user_id, &saved_session.token);
                restored.sessions.insert(saved_session.token, session);
            }
            if !using_legacy || has_sessions {
                disconnected.retain(|id, _| token_users.contains(id));
                state
                    .users
                    .retain(|user| token_users.contains(&user.user_id));
            }
            if (!using_legacy || has_sessions)
                && !state.host_id.is_empty()
                && !disconnected.contains_key(&state.host_id)
            {
                state.host_id.clear();
                for user in &mut state.users {
                    user.is_host = false;
                }
            }
            let owner_id =
                if (using_legacy && !has_sessions) || disconnected.contains_key(&saved.owner_id) {
                    saved.owner_id
                } else {
                    String::new()
                };
            let host_disconnected_at = if state.host_id.is_empty() {
                None
            } else if let Some(at) = saved.host_disconnected_at.filter(|at| !at.is_zero()) {
                Some(shift(at)?)
            } else {
                disconnected.get(&state.host_id).map(|s| s.disconnect_at)
            };
            let suggestions = saved
                .pending_suggestions
                .into_iter()
                .map(|s| {
                    (
                        s.id.clone(),
                        Suggestion {
                            id: s.id,
                            from_user_id: s.from_user_id,
                            from_username: s.from_username,
                            track: s.track.map(TrackRecord::from_persisted),
                        },
                    )
                })
                .collect();
            let notices = saved
                .pending_notices
                .into_iter()
                .filter(|(id, _)| disconnected.contains_key(id))
                .map(|(id, notices)| {
                    let notices = notices
                        .into_iter()
                        .filter_map(|n| {
                            if n.suggestion_id.is_empty() {
                                return None;
                            }
                            match n.msg_type.as_str() {
                                MSG_TYPE_SUGGESTION_APPROVED => Some(PendingNotice::Approved {
                                    suggestion_id: n.suggestion_id,
                                    track: n.track.map(TrackRecord::from_persisted),
                                }),
                                MSG_TYPE_SUGGESTION_REJECTED => Some(PendingNotice::Rejected {
                                    suggestion_id: n.suggestion_id,
                                    reason: n.reason,
                                }),
                                _ => None,
                            }
                        })
                        .take(MAX_SUGGESTIONS_PER_USER)
                        .collect();
                    (id, notices)
                })
                .collect();
            // Reinicio (ronda 21): una sala que sonaba restaura EN PAUSA
            // en la posición guardada — el downtime no se salta ni la
            // pista avanza sola sin nadie conectado. Reanudar es un
            // play explícito de quien vuelva.
            if state.is_playing {
                state.is_playing = false;
                state.position = validation::clamp_position_for_track(
                    state.position,
                    state.current_track().map(|t| t.info().duration),
                );
                state.last_update = self.now_ms();
                state.revision = state.revision.wrapping_add(1);
            }
            // Extensiones persistidas (ronda 21); ausentes en bases
            // viejas = defaults. Todo se sanea/clampa al restaurar: la
            // base es entrada no confiable como cualquier otra.
            let extensions = saved.extensions.filter(|e| e.version == 1);
            let bc = match extensions.as_ref().and_then(|e| e.bc.as_ref()) {
                Some(saved_bc) => crate::bitchord_api::BcRoomExt {
                    max_members: if saved_bc.max_members <= 0 {
                        0
                    } else {
                        saved_bc.max_members.clamp(
                            crate::bitchord_api::BC_MAX_MEMBERS_MIN,
                            crate::bitchord_api::BC_MAX_MEMBERS_MAX,
                        )
                    },
                    host_only_control: saved_bc.host_only_control,
                    autoplay_enabled: saved_bc.autoplay_enabled,
                    last_activity_ms: saved_bc.last_activity_ms,
                    queue_seq: saved_bc.queue_seq,
                    played_ids: {
                        let mut ids: Vec<String> = saved_bc
                            .played_ids
                            .iter()
                            .filter(|id| !id.is_empty() && id.len() <= MAX_TRACK_ID_LENGTH)
                            .cloned()
                            .collect();
                        if ids.len() > 16 {
                            ids.drain(..ids.len() - 16);
                        }
                        ids.into_iter().collect()
                    },
                    members_meta: saved_bc
                        .members_meta
                        .iter()
                        .filter(|(id, _)| !id.is_empty() && id.len() <= 128)
                        .take(128)
                        .map(|(id, m)| {
                            (
                                id.clone(),
                                crate::bitchord_api::BcMemberMeta {
                                    member_id: validation::sanitize_string(&m.member_id, 64),
                                    avatar_url: m.avatar_url.clone().filter(|a| {
                                        a.len() <= 1000
                                            && (a.starts_with("http://")
                                                || a.starts_with("https://"))
                                    }),
                                    display_name: validation::sanitize_string(&m.display_name, 80),
                                    device_id: validation::sanitize_string(&m.device_id, 128),
                                    joined_at_ms: m.joined_at_ms.max(0),
                                    last_seen_ms: m.last_seen_ms.max(0),
                                },
                            )
                        })
                        .collect(),
                    created_at_ms: saved_bc.created_at_ms.max(0),
                    updated_by: saved_bc.updated_by.clone(),
                    started_by: saved_bc.started_by.clone(),
                    started_by_name: saved_bc.started_by_name.clone(),
                },
                None => crate::bitchord_api::BcRoomExt::default(),
            };
            let mochy = extensions.and_then(|e| e.mochy).map(|saved_mochy| {
                let size = saved_mochy
                    .size
                    .clamp(2, crate::mochy_api::MOCHY_MAX_ROOM_SIZE);
                let mut seats = saved_mochy.seats;
                seats.resize(size as usize, None);
                // Asientos de quien ya no es miembro: fuera.
                for seat in seats.iter_mut() {
                    if seat
                        .as_ref()
                        .is_some_and(|id| !disconnected.contains_key(id))
                    {
                        *seat = None;
                    }
                }
                crate::mochy_api::MochyRoomExt {
                    size,
                    size_cap: saved_mochy.size_cap,
                    room_based: saved_mochy.room_based,
                    password: validation::sanitize_string(&saved_mochy.password, 128),
                    host_key: validation::sanitize_string(&saved_mochy.host_key, 128),
                    seats,
                    // next restaurado re-limpio como uno en vivo (ronda 23).
                    next_track: saved_mochy
                        .next_track
                        .as_ref()
                        .and_then(crate::mochy_api::clean_track_pub),
                    next_from_host: saved_mochy.next_from_host,
                    artists_by_track: saved_mochy
                        .artists_by_track
                        .into_iter()
                        .filter(|(id, artists)| {
                            !id.is_empty() && id.len() <= MAX_TRACK_ID_LENGTH && artists.len() <= 10
                        })
                        .take(128)
                        .collect(),
                    isrc_by_track: saved_mochy
                        .isrc_by_track
                        .into_iter()
                        .filter(|(id, isrc)| {
                            !id.is_empty() && id.len() <= MAX_TRACK_ID_LENGTH && isrc.len() <= 64
                        })
                        .take(128)
                        .collect(),
                    speed: if saved_mochy.speed.is_finite() {
                        saved_mochy.speed.clamp(0.25, 4.0)
                    } else {
                        1.0
                    },
                    ..crate::mochy_api::MochyRoomExt::default()
                }
            });
            // Speed de bases viejas vivía solo en la extensión Mochy:
            // el núcleo la adopta al restaurar (ronda 23).
            if (state.speed - 1.0).abs() < f64::EPSILON
                && let Some(ext) = &mochy
            {
                state.speed = ext.speed;
            }
            let room = self.new_room(
                code.clone(),
                RoomInner {
                    state,
                    disconnected,
                    owner_id,
                    track_revision: saved.track_revision,
                    host_disconnected_at,
                    suggestions,
                    notices,
                    bc,
                    mochy,
                    ..RoomInner::default()
                },
            );
            restored.rooms.insert(code, room);
        }
        {
            let mut registry = self.registry.write();
            if !registry.clients.is_empty() {
                return Err(StoreError(
                    "cannot restore state while clients are connected".into(),
                ));
            }
            *registry = restored;
            for room in registry.rooms.values() {
                self.mark_dirty(room);
            }
            for code in skipped {
                self.mark_removed(&self.new_room(code, RoomInner::default()));
            }
        }
        if legacy_bytes.is_some() {
            self.flush_state(true).await?;
            let store = self.store.clone();
            tokio::task::spawn_blocking(move || store.consume_legacy_state())
                .await
                .map_err(|e| StoreError(e.to_string()))??;
            if file_exists {
                match std::fs::remove_file(file_path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(StoreError(format!(
                            "failed to remove migrated legacy state: {e}"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

// Go matches JSON field names without case sensitivity; dictionary keys stay exact.
fn decode_persisted<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, serde_json::Error> {
    use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
    struct Normalize {
        dictionary: bool,
    }
    impl<'de> DeserializeSeed<'de> for Normalize {
        type Value = serde_json::Value;
        fn deserialize<D: serde::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for Normalize {
        type Value = serde_json::Value;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("JSON state")
        }
        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            const FIELDS: &[&str] = &[
                "server_shutdown_time",
                "rooms",
                "sessions",
                "room",
                "code",
                "host_id",
                "owner_id",
                "track_revision",
                "state",
                "disconnected_users",
                "pending_suggestions",
                "host_disconnected_at",
                "pending_notices",
                "token",
                "user_id",
                "username",
                "room_code",
                "is_host",
                "disconnect_at",
                "users",
                "current_track",
                "is_playing",
                "position",
                "last_update",
                "volume",
                "queue",
                "revision",
                "queue_title",
                "is_connected",
                "id",
                "title",
                "artist",
                "album",
                "duration",
                "thumbnail",
                "suggested_by",
                "from_user_id",
                "from_username",
                "track",
                "type",
                "suggestion_id",
                "reason",
                "UserID",
                "Username",
                "RoomCode",
                "IsHost",
                "DisconnectAt",
            ];
            let mut value = serde_json::Map::new();
            while let Some(key) = map.next_key::<String>()? {
                let canonical = if self.dictionary {
                    key
                } else {
                    FIELDS
                        .iter()
                        .find(|field| field.eq_ignore_ascii_case(&key))
                        .map_or(key.clone(), |field| (*field).into())
                };
                let dictionary = !self.dictionary
                    && matches!(canonical.as_str(), "disconnected_users" | "pending_notices");
                value.insert(canonical, map.next_value_seed(Normalize { dictionary })?);
            }
            Ok(value.into())
        }
        fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
            let mut values = Vec::new();
            while let Some(value) = seq.next_element_seed(Normalize { dictionary: false })? {
                values.push(value);
            }
            Ok(values.into())
        }
        fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
            Ok(value.into())
        }
        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Ok(value.into())
        }
        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
            Ok(value.into())
        }
        fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
            serde_json::Number::from_f64(value)
                .map(Into::into)
                .ok_or_else(|| E::custom("invalid JSON number"))
        }
        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(value.into())
        }
        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(serde_json::Value::Null)
        }
    }
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let value = DeserializeSeed::deserialize(Normalize { dictionary: false }, &mut deserializer)?;
    deserializer.end()?;
    serde_json::from_value(value)
}

#[cfg(test)]
mod tests_ronda22 {
    use super::generate_id;
    use std::collections::HashSet;

    #[test]
    fn generate_id_es_aleatorio_y_sin_colisiones() {
        let ids: HashSet<String> = (0..1_000).map(|_| generate_id("user")).collect();
        assert_eq!(ids.len(), 1_000);
        for id in &ids {
            let hex = id.strip_prefix("user_").unwrap();
            assert_eq!(hex.len(), 32);
            assert!(hex.bytes().all(|b| b.is_ascii_hexdigit()));
        }
    }
}
