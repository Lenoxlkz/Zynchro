use crate::{
    client::{Client, broadcast},
    config::*,
    lifecycle::{assign_host, deliver_host_change, pick_deputy, remove_user_data},
    model::*,
    playback::{broadcast_playback, policy_queue_snapshot},
    policy::policy_state,
    server::{
        AppResult, HostFace, RequestContext, Room, RoomInner, Server, decode, error, generate_id,
        generate_room_code, generate_token,
    },
    validation::sanitize_string,
    wire::{self, DecodedRequest, PlaybackAction, pb},
};
use prost::Message as _;
use std::{
    sync::{Arc, Weak},
    time::Instant,
};

/// Join aprobado listo para entregar (ver `approve_join_locked`).
pub(crate) struct ApprovedJoin {
    joining: Arc<Client>,
    state: RoomState,
    clients: Vec<Arc<Client>>,
    username: String,
    user_id: String,
    token: String,
}

/// Aplica la aprobación de una sugerencia sobre el estado (gate e
/// `inner.write()` retenidos por el llamador): la pista entra AL FRENTE
/// de la upcoming con `suggested_by` del autor; si ya suena o ya está en
/// cola es idempotente (`already=true`, sin duplicar — ronda 12). El
/// llamador retira el registro de `inner.suggestions` y entrega el
/// broadcast/aviso. Compartido por la aprobación manual del anfitrión
/// Metrolist/Mochy y la auto-aprobación con anfitrión BitChord (ronda 19).
pub(crate) fn apply_suggestion_approval(
    inner: &mut RoomInner,
    suggestion: &mut Suggestion,
    now_ms: i64,
) -> AppResult<(PlaybackAction, bool)> {
    let already = if let Some(track) = &suggestion.track {
        // Idempotente primero (ronda 22): con la cola llena y la pista ya
        // sonando/en cola, aprobar debe limpiar el registro, no rebotar
        // `queue_full` dejando el banner vivo reintentando para siempre.
        let already = inner
            .state
            .current_track()
            .is_some_and(|t| t.id() == track.id())
            || inner.state.queue().iter().any(|t| t.id() == track.id());
        if !already {
            if inner.state.queue().len() >= MAX_QUEUE_SIZE {
                return Err(error("queue_full", "Queue is full"));
            }
            let mut info = track.to_info();
            info.suggested_by = suggestion.from_username.clone();
            let track = TrackRecord::from_persisted(info);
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
            queue.insert(0, track.clone());
            inner.state.set_queue(QueueRecord::new(queue));
            // La cola comunicada a BitChord cambió (ronda 18).
            inner.bc.queue_seq = inner.bc.queue_seq.wrapping_add(1);
            suggestion.track = Some(track);
        }
        already
    } else {
        false
    };
    if !already {
        inner.state.revision = inner.state.revision.wrapping_add(1);
    }
    let payload = PlaybackAction {
        action: ACTION_QUEUE_ADD.into(),
        track_info: suggestion.track.clone(),
        insert_next: true,
        queue: (!inner.state.queue().is_empty()).then(|| inner.state.queue().clone()),
        server_time: now_ms,
        revision: inner.state.revision,
        ..PlaybackAction::default()
    };
    Ok((payload, already))
}

impl Server {
    pub(crate) async fn create_room(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        if client.tier != crate::policy::UaTier::Allow {
            return Err(error(
                "host_not_allowed",
                "This client is not allowed to host rooms",
            ));
        }
        let p: pb::CreateRoomPayload = decode(request, "Invalid create room payload")?;
        if p.username.is_empty() {
            return Err(error("missing_username", "Username is required"));
        }
        if client.room().is_some() {
            return Err(error(
                "already_in_room",
                "Leave the current room before creating another",
            ));
        }
        if client.pending_room().is_some() {
            return Err(error(
                "already_pending",
                "Cancel the pending join request before creating a room",
            ));
        }
        let username = sanitize_string(p.username, MAX_USERNAME_LENGTH);
        if username.is_empty() {
            return Err(error("invalid_username", "Username is invalid"));
        }
        if self.registry.read().rooms.len() >= MAX_ROOMS {
            return Err(error("room_limit_reached", "Server is at room capacity"));
        }
        if !client.source.is_empty() {
            let now = Instant::now();
            let mut registry = self.registry.write();
            if registry
                .room_creates
                .get(&client.source)
                .is_none_or(|(start, _)| now.duration_since(*start) >= ROOM_CREATE_WINDOW)
            {
                registry
                    .room_creates
                    .retain(|_, (start, _)| now.duration_since(*start) < ROOM_CREATE_WINDOW);
                registry
                    .room_creates
                    .insert(client.source.clone(), (now, 0));
            }
            let (_, count) = registry.room_creates.get_mut(&client.source).unwrap();
            if *count >= MAX_ROOM_CREATES_PER_SOURCE {
                return Err(error(
                    "rate_limited",
                    "Too many rooms created; try again in a minute",
                ));
            }
            *count += 1;
        }
        let user_id = client.id();
        let token = generate_token();
        // Reserva atómica del alias (ronda 21): el candidato se elige y
        // la sala se inserta bajo el mismo `registry.write()` — antes
        // dos creaciones simultáneas podían quedarse con el mismo
        // prefijo de 6 y el alias quedaba ambiguo para siempre.
        let code = {
            let mut registry = self.registry.write();
            if registry.rooms.len() >= MAX_ROOMS {
                return Err(error("room_limit_reached", "Server is at room capacity"));
            }
            {
                let identity = client.identity.read();
                if identity.room.upgrade().is_some() {
                    return Err(error("already_in_room", "You are already in a room"));
                }
                if identity.pending.upgrade().is_some() {
                    return Err(error(
                        "already_pending",
                        "Cancel the pending join request before creating a room",
                    ));
                }
            }
            let mut code = None;
            for _ in 0..MAX_ROOM_CODE_ATTEMPTS {
                let candidate = generate_room_code();
                let alias_taken = registry
                    .rooms
                    .keys()
                    .any(|live| live.starts_with(crate::codes::alias_of(&candidate)));
                if !alias_taken && !registry.rooms.contains_key(&candidate) {
                    code = Some(candidate);
                    break;
                }
            }
            let code = code.ok_or_else(|| error("server_error", "Failed to create room"))?;
            let mut state = RoomState::default();
            state.room_code = code.clone();
            state.host_id = user_id.clone();
            state.users = vec![UserInfo {
                user_id: user_id.clone(),
                username: username.clone(),
                is_host: true,
                is_connected: true,
            }];
            state.last_update = self.now_ms();
            state.volume = 1.0;
            let mut inner = RoomInner {
                host: Some(client.clone()),
                clients: [(user_id.clone(), client.clone())].into(),
                state,
                ..RoomInner::default()
            };
            // Meta BitChord real desde el nacimiento (ronda 24).
            crate::bitchord_api::ensure_bc_meta(
                &mut inner,
                &user_id,
                self.now_ms(),
                Some(&username),
                None,
                None,
            );
            let room = self.new_room(code.clone(), inner);
            {
                let mut identity = client.identity.write();
                identity.affiliation_started = true;
                identity.room = Arc::downgrade(&room);
                identity.username = username;
                identity.token = token.clone();
            }
            registry.active_tokens.insert(token.clone(), client.clone());
            registry.index_token(&code, &user_id, &token);
            registry.rooms.insert(code.clone(), room.clone());
            self.mark_dirty(&room);
            code
        };
        context.reply_pb(
            client,
            MSG_TYPE_ROOM_CREATED,
            &pb::RoomCreatedPayload {
                room_code: code,
                user_id,
                session_token: token,
            },
        );
        Ok(())
    }
    pub(crate) async fn join_room(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::JoinRoomPayload = decode(request, "Invalid join room payload")?;
        if p.username.is_empty() {
            return Err(error("missing_username", "Username is required"));
        }
        if client.room().is_some() {
            return Err(error(
                "already_in_room",
                "Leave the current room before joining another",
            ));
        }
        if client.pending_room().is_some() {
            return Err(error(
                "already_pending",
                "You already have a pending join request",
            ));
        }
        let username = sanitize_string(p.username, MAX_USERNAME_LENGTH);
        if username.is_empty() {
            return Err(error("invalid_username", "Username is invalid"));
        }
        if p.room_code.is_empty() {
            return Err(error("missing_room_code", "Room code is required"));
        }
        // Normalización unificada Metrolist + BitChord: mayúsculas, sin
        // separadores y con O/I/L → 0/1/0 para compartir códigos entre apps.
        let code = crate::codes::normalize_code(&p.room_code);
        let code = sanitize_string(&code, MAX_ROOM_CODE_LENGTH);
        if code.is_empty() {
            return Err(error("invalid_room_code", "Room code is invalid"));
        }
        // Resolución del código compartido: exacta, alias de 6 BitChord o el
        // truco «00» (un invitado BitChord comparte su código de 6 con «00»
        // añadidos para que quepa en las 8 celdas de Metrolist: el usuario
        // Metrolist teclea esos 8 y aquí se revierte el relleno).
        // Límite de intentos por alias de 6 (ronda 21): 3 fallos por
        // fuente en 10 min bloquean el alias (también con relleno «00»);
        // el código completo de 8 no cuenta ni se bloquea.
        if self.alias_join_blocked(&client.source, &code) {
            return Err(error(
                "rate_limited",
                "Too many failed join attempts; try again in a few minutes",
            ));
        }
        let room = {
            let registry = self.registry.read();
            let resolved =
                crate::codes::resolve_alias(&code, registry.rooms.keys().map(String::as_str));
            resolved.and_then(|resolved| registry.rooms.get(&resolved).cloned())
        };
        let Some(room) = room else {
            self.alias_join_failed(&client.source, &code);
            return Err(error("room_not_found", "Room not found"));
        };
        self.alias_join_succeeded(&client.source, &code);
        // El gate vive solo en el bloque de registro: el auto-approve final
        // (anfitrión BitChord/Mochy) despacha APPROVE_JOIN al núcleo, que
        // toma el gate de nuevo — mantenerlo aquí interbloquearía.
        let (id, host, auto_approve) = {
            let _gate = room.sync_gate.lock().await;
            let id = client.id();
            let host = {
                let mut registry = self.registry.write();
                if !registry.registered(&room) {
                    return Err(error("room_not_found", "Room not found"));
                }
                client.identity.write().username = username.clone();
                let mut inner = room.inner.write();
                if inner.clients.contains_key(&id) {
                    return Err(error("already_in_room", "You are already in this room"));
                }
                if inner.pending_joins.contains_key(&id) {
                    return Err(error(
                        "already_pending",
                        "Your join request is already pending",
                    ));
                }
                if inner.members() >= crate::bitchord_api::effective_max_members(&inner) as usize {
                    return Err(error("room_full", "Room is full"));
                }
                if inner.pending_joins.len() >= MAX_PENDING_JOINS {
                    return Err(error("too_many_pending", "Too many pending join requests"));
                }
                if inner.state.host_id.is_empty() {
                    return Err(error("room_invalid", "Room is no longer valid"));
                }
                {
                    let mut identity = client.identity.write();
                    identity.affiliation_started = true;
                    if identity.room.upgrade().is_some() || identity.pending.upgrade().is_some() {
                        return Err(error(
                            "already_pending",
                            "You already have a pending join request",
                        ));
                    }
                    identity.pending = Arc::downgrade(&room);
                }
                inner.pending_joins.insert(id.clone(), client.clone());
                inner
                    .pending_since
                    .insert(id.clone(), std::time::Instant::now());
                // El token de sesión se genera aquí (identidad del solicitante)
                // y se indexa a la sala de inmediato: los clientes BitChord que
                // quedan a la espera de aprobación del anfitrión ya pueden abrir
                // su WS (la validación pre-upgrade reconoce el asiento).
                if client.identity.read().token.is_empty() {
                    let pending_token = generate_token();
                    client.identity.write().token = pending_token.clone();
                    registry
                        .active_tokens
                        .insert(pending_token.clone(), client.clone());
                    registry.index_token(&room.code, &id, &pending_token);
                }
                let auto = inner
                    .host
                    .as_ref()
                    .is_some_and(|h| h.is_bitchord() || h.is_mochy());
                if inner.host_disconnected_at.is_none() {
                    inner.host.clone()
                } else {
                    None
                }
                .map(|host| (host, auto))
            };
            match host {
                Some((host, auto)) => (id, Some(host), auto),
                None => (id, None, false),
            }
        };
        if let Some(host) = &host {
            host.send(
                MSG_TYPE_JOIN_REQUEST,
                &pb::JoinRequestPayload {
                    user_id: id.clone(),
                    username,
                },
                0,
            );
        }
        // Anfitrión BitChord/Mochy: sus protocolos no tienen banner de
        // aprobación (el backend Go original aprueba directo), así que el
        // servidor resuelve la solicitud en el acto desde el lado host.
        // El APPROVE se despacha FUERA del gate (el approve_join del núcleo
        // toma el suyo propio); el Box::pin rompe la recursión async.
        if auto_approve && let Some(host_client) = host {
            let request = wire::encode_envelope(
                MSG_TYPE_APPROVE_JOIN,
                pb::ApproveJoinPayload { user_id: id }.encode_to_vec(),
                0,
                false,
            );
            Box::pin(self.handle_message(&host_client, request, self.now_ms())).await;
        }
        Ok(())
    }
    pub(crate) async fn approve_join(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::ApproveJoinPayload = decode(request, "Invalid approve join payload")?;
        if p.user_id.is_empty() {
            return Err(error("missing_user_id", "User ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let approved = self.approve_join_locked(&room, client, &p.user_id)?;
        self.deliver_approved_join(&room, approved);
        Ok(())
    }

    /// Aprobación de join con el `sync_gate` ya retenido (ronda 19): la
    /// comparten el banner del anfitrión Metrolist y la resolución
    /// automática cuando el anfitrión pasa a BitChord/Mochy por
    /// transferencia/failover — esos protocolos no tienen banner y un
    /// join pendiente de la era Metrolist quedaba atascado para siempre.
    pub(crate) fn approve_join_locked(
        &self,
        room: &Arc<Room>,
        client: &Arc<Client>,
        user_id: &str,
    ) -> AppResult<ApprovedJoin> {
        let token;
        let (joining, state, clients, username) = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can approve join requests"));
            }
            let joining = inner
                .pending_joins
                .get(user_id)
                .cloned()
                .ok_or_else(|| error("join_request_not_found", "Join request not found"))?;
            if joining.is_closed() {
                inner.pending_joins.remove(user_id);
                joining.identity.write().pending = Weak::new();
                return Err(error("user_disconnected", "User has disconnected"));
            }
            // Límite efectivo: la extensión BitChord (2–10) prima sobre el
            // tope global cuando la sala se creó por el protocolo REST.
            if inner.members() >= crate::bitchord_api::effective_max_members(&inner) as usize {
                return Err(error("room_full", "Room is full"));
            }
            let username = {
                let mut identity = joining.identity.write();
                identity.affiliation_started = true;
                if identity.room.upgrade().is_some() {
                    inner.pending_joins.remove(user_id);
                    identity.pending = Weak::new();
                    return Err(error(
                        "user_unavailable",
                        "User already joined another room",
                    ));
                }
                identity.room = Arc::downgrade(room);
                identity.pending = Weak::new();
                // Token de la sesión pendiente (join_room ya lo generó e
                // indexó; el cliente BitChord espera su WS con él). Si faltara
                // (client del protocolo Metrolist puro), se genera uno.
                if identity.token.is_empty() {
                    identity.token = generate_token();
                }
                token = identity.token.clone();
                identity.username.clone()
            };
            inner.pending_joins.remove(user_id);
            // Asiento recién aprobado sin socket (join REST BitChord): el
            // TTL para abrir el WebSocket corre desde la aprobación.
            if !joining.framed.load(std::sync::atomic::Ordering::Relaxed) {
                joining.mark_rest_seat();
            }
            inner.clients.insert(user_id.to_owned(), joining.clone());
            inner.empty_since = None;
            // Sin duplicados en la lista de miembros: el reingreso de un
            // usuario desconectado reactiva su asiento (el mismo user_id ya
            // está en users con is_connected=false) y no añade una entrada
            // nueva — el fantasma «Desconectado» desaparece al aprobar.
            if let Some(user) = inner
                .state
                .users
                .iter_mut()
                .find(|user| user.user_id == user_id)
            {
                user.is_connected = true;
                user.username = username.clone();
                user.is_host = false;
            } else {
                inner.state.users.push(UserInfo {
                    user_id: user_id.to_owned(),
                    username: username.clone(),
                    is_host: false,
                    is_connected: true,
                });
            }
            crate::bitchord_api::ensure_bc_meta(
                &mut inner,
                user_id,
                self.now_ms(),
                Some(&username),
                None,
                None,
            );
            inner.disconnected.remove(user_id);
            registry
                .active_tokens
                .insert(token.clone(), joining.clone());
            registry.index_token(&room.code, user_id, &token);
            self.mark_dirty(room);
            let clients = inner
                .clients()
                .into_iter()
                .filter(|c| !Arc::ptr_eq(c, &joining))
                .collect::<Vec<_>>();
            (
                joining,
                inner.state.live_snapshot(self.now_ms()),
                clients,
                username,
            )
        };
        Ok(ApprovedJoin {
            joining,
            state,
            clients,
            username,
            user_id: user_id.to_owned(),
            token,
        })
    }

    pub(crate) fn deliver_approved_join(&self, room: &Arc<Room>, approved: ApprovedJoin) {
        let rewritten = policy_state(
            &approved.state,
            approved.joining.tier,
            &approved.joining.policy.advert_title,
        );
        approved.joining.send_payload(
            MSG_TYPE_JOIN_APPROVED,
            wire::encode_join_approved(
                &room.code,
                &approved.user_id,
                &approved.token,
                Some(&rewritten),
            ),
            0,
        );
        policy_queue_snapshot(&approved.joining, &approved.state);
        broadcast(
            &approved.clients,
            MSG_TYPE_USER_JOINED,
            &pb::UserJoinedPayload {
                user_id: approved.user_id,
                username: approved.username,
            },
        );
    }

    pub(crate) async fn reject_join(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::RejectJoinPayload = decode(request, "Invalid reject join payload")?;
        if p.user_id.is_empty() {
            return Err(error("missing_user_id", "User ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        self.reject_join_locked(&room, client, &p.user_id, p.reason)
    }

    /// Rechazo de join con el gate retenido (ver `approve_join_locked`).
    pub(crate) fn reject_join_locked(
        &self,
        room: &Arc<Room>,
        client: &Arc<Client>,
        user_id: &str,
        reason: String,
    ) -> AppResult {
        let joining = {
            let inner = room.inner.read();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can reject join requests"));
            }
            inner
                .pending_joins
                .get(user_id)
                .cloned()
                .ok_or_else(|| error("join_request_not_found", "Join request not found"))?
        };
        let mut reason = sanitize_string(reason, MAX_TRACK_TITLE_LENGTH);
        if reason.is_empty() {
            reason = DEFAULT_JOIN_REJECTION.into();
        }
        joining.send(
            MSG_TYPE_JOIN_REJECTED,
            &pb::JoinRejectedPayload { reason },
            0,
        );
        room.inner.write().pending_joins.remove(user_id);
        joining.identity.write().pending = Weak::new();
        Ok(())
    }

    /// Resuelve joins y sugerencias pendientes según la cara del nuevo
    /// anfitrión (ronda 19). Se llama con el `sync_gate` retenido tras
    /// todo cambio/reclaim de anfitrión (transfer, leave, failover,
    /// expiración, reconnect del dueño):
    /// - Metrolist: banner `join_request` + `suggestion_received` (como
    ///   siempre; su toggle o su decisión resuelven).
    /// - BitChord/Mochy: sin banner en su protocolo → joins
    ///   auto-aprobados (rechazo visible si la sala está llena);
    ///   sugerencias: con BitChord se auto-aprueban a la cola en
    ///   democracia o se rechazan con aviso en host-only; con Mochy
    ///   quedan en su lista `suggestions` para que decida.
    /// - Sin anfitrión: quedan pendientes hasta que haya uno.
    pub(crate) fn resolve_pending_for_host(&self, room: &Arc<Room>) {
        let (face, host) = {
            let inner = room.inner.read();
            (inner.host_face(), inner.host.clone())
        };
        let Some(host) = host else { return };
        match face {
            HostFace::None => {}
            HostFace::Metrolist => {
                let (joins, suggestions) = {
                    let inner = room.inner.read();
                    (
                        inner
                            .pending_joins
                            .values()
                            .filter(|c| !c.is_closed())
                            .map(|c| pb::JoinRequestPayload {
                                user_id: c.id(),
                                username: c.username(),
                            })
                            .collect::<Vec<_>>(),
                        inner.suggestions.values().cloned().collect::<Vec<_>>(),
                    )
                };
                for join in joins {
                    host.send(MSG_TYPE_JOIN_REQUEST, &join, 0);
                }
                for suggestion in suggestions {
                    host.send_payload(
                        MSG_TYPE_SUGGESTION_RECEIVED,
                        wire::encode_suggestion_received(&suggestion),
                        0,
                    );
                }
            }
            HostFace::BitChord | HostFace::Mochy => {
                let pending: Vec<String> = {
                    let inner = room.inner.read();
                    inner.pending_joins.keys().cloned().collect()
                };
                for user_id in pending {
                    match self.approve_join_locked(room, &host, &user_id) {
                        Ok(approved) => self.deliver_approved_join(room, approved),
                        Err(failure) if failure.code == "room_full" => {
                            let _ = self.reject_join_locked(
                                room,
                                &host,
                                &user_id,
                                "Room is full".into(),
                            );
                        }
                        Err(_) => {}
                    }
                }
                if face == HostFace::BitChord {
                    self.resolve_suggestions_for_bc_host(room);
                } else if !room.inner.read().suggestions.is_empty() {
                    // Solo si hay pendientes: al reclamar su asiento el
                    // anfitrión Mochy espera su `welcome`, no una lista
                    // vacía previa.
                    crate::mochy_api::broadcast_mochy_suggestions_from(self, room);
                }
            }
        }
    }

    /// Resuelve TODAS las sugerencias pendientes con anfitrión BitChord
    /// (ronda 19): BitChord no tiene banner ni lista de sugerencias, así
    /// que dejarlas pendientes era un agujero negro. En democracia se
    /// auto-aprueban a la cola (al frente, en orden de llegada) y el
    /// autor recibe su aviso `approved` traducido; con
    /// `hostOnlyControl` se rechazan con aviso visible al autor. Se
    /// llama con el gate retenido (sugerencia nueva, cambio de
    /// anfitrión a BitChord o volteo del flag por el anfitrión BC).
    pub(crate) fn resolve_suggestions_for_bc_host(&self, room: &Arc<Room>) {
        let (host_only, mut pending) = {
            let mut inner = room.inner.write();
            if inner.host_face() != HostFace::BitChord {
                return;
            }
            let pending: Vec<Suggestion> = std::mem::take(&mut inner.suggestions)
                .into_values()
                .collect();
            (inner.host_only_control(), pending)
        };
        if pending.is_empty() {
            return;
        }
        let mut notices: Vec<(String, PendingNotice)> = Vec::new();
        let mut payloads: Vec<PlaybackAction> = Vec::new();
        if host_only {
            for suggestion in pending {
                notices.push((
                    suggestion.from_user_id.clone(),
                    PendingNotice::Rejected {
                        suggestion_id: suggestion.id,
                        reason: "Only the host can control the music in this party.".into(),
                    },
                ));
            }
        } else {
            // Al frente en orden de llegada: aprobar en orden inverso con
            // insert(0) deja el bloque [primera, segunda, …] delante.
            pending.reverse();
            for mut suggestion in pending {
                let applied = {
                    let mut inner = room.inner.write();
                    apply_suggestion_approval(&mut inner, &mut suggestion, self.now_ms())
                };
                match applied {
                    Ok((payload, _already)) => {
                        payloads.push(payload);
                        notices.push((
                            suggestion.from_user_id.clone(),
                            PendingNotice::Approved {
                                suggestion_id: suggestion.id,
                                track: suggestion.track,
                            },
                        ));
                    }
                    Err(failure) => {
                        notices.push((
                            suggestion.from_user_id.clone(),
                            PendingNotice::Rejected {
                                suggestion_id: suggestion.id,
                                reason: failure.message,
                            },
                        ));
                    }
                }
            }
            payloads.reverse();
        }
        self.mark_dirty(room);
        let clients = room.inner.read().clients();
        for payload in &payloads {
            broadcast_playback(&clients, payload);
        }
        crate::bitchord_api::notify_bc_state_and_queue_sync(room, self.now_ms());
        crate::mochy_api::broadcast_mochy_suggestions_from(self, room);
        crate::mochy_api::broadcast_mochy_state_from(self, room);
        for (author, notice) in notices {
            self.deliver_notice(room, &author, notice);
        }
    }
    pub(crate) async fn transfer_host(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::TransferHostPayload = decode(request, "Invalid transfer host payload")?;
        if p.new_host_id.is_empty() {
            return Err(error("missing_user_id", "New host user ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (change, clients) = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can transfer ownership"));
            }
            if p.new_host_id == client.id() {
                return Err(error("cannot_transfer_to_self", "You are already the host"));
            }
            let target = inner
                .clients
                .get(&p.new_host_id)
                .filter(|c| !c.is_closed())
                .cloned()
                .ok_or_else(|| error("user_not_found", "Target user not found in room"))?;
            if !target.can_host() {
                return Err(error(
                    "host_not_allowed",
                    "That user's client is not allowed to host rooms",
                ));
            }
            inner.owner_id.clear();
            let change = assign_host(&mut inner, Some(target));
            self.mark_dirty(&room);
            (change, inner.clients())
        };
        deliver_host_change(self, &room, &clients, change);
        Ok(())
    }
    pub(crate) async fn kick_user(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::KickUserPayload = decode(request, "Invalid kick user payload")?;
        if p.user_id.is_empty() {
            return Err(error("missing_user_id", "User ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (target, username) = {
            let inner = room.inner.read();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can kick users"));
            }
            if p.user_id == client.id() {
                return Err(error("cannot_kick_self", "You cannot kick yourself"));
            }
            let target = inner.clients.get(&p.user_id).cloned();
            let username = if let Some(target) = &target {
                target.username()
            } else {
                inner
                    .disconnected
                    .get(&p.user_id)
                    .ok_or_else(|| error("user_not_found", "User not found in room"))?
                    .username
                    .clone()
            };
            (target, username)
        };
        let mut reason = sanitize_string(p.reason, MAX_TRACK_TITLE_LENGTH);
        if reason.is_empty() {
            reason = DEFAULT_KICK_REASON.into();
        }
        if let Some(target) = &target {
            if target.is_mochy() {
                // Bye+cierre Mochy sea quien sea el anfitrión que expulsa
                // (ronda 20); el kicked Protobuf le era invisible.
                crate::mochy_api::mochy_enqueue_json(
                    target,
                    &serde_json::json!({ "t": "bye", "reason": "kicked" }),
                );
                target.close(1008, "kicked");
            } else {
                target.send(MSG_TYPE_KICKED, &pb::KickedPayload { reason }, 0);
            }
        }
        let clients = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            inner.clients.remove(&p.user_id);
            inner.disconnected.remove(&p.user_id);
            registry.revoke_user(&room.code, &p.user_id);
            remove_user_data(&mut inner, &p.user_id);
            if let Some(target) = target {
                target.identity.write().room = Weak::new();
            }
            self.mark_dirty(&room);
            inner.clients()
        };
        broadcast(
            &clients,
            MSG_TYPE_USER_LEFT,
            &pb::UserLeftPayload {
                user_id: p.user_id,
                username,
            },
        );
        Ok(())
    }
    pub(crate) async fn leave_room(&self, client: &Arc<Client>) {
        if client.room().is_none() {
            self.remove_pending_join(client).await;
            if client.room().is_none() {
                client.identity.write().id = generate_id("user");
                return;
            }
        }
        let Some(room) = client.room() else {
            return;
        };
        let _gate = room.sync_gate.lock().await;
        let id = client.id();
        let username = client.username();
        let (clients, change, empty, dead) = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            if !inner.active(client) {
                client.identity.write().room = Weak::new();
                return;
            }
            let was_host = inner.is_host(client);
            inner.clients.remove(&id);
            inner.pending_joins.remove(&id);
            inner.disconnected.remove(&id);
            remove_user_data(&mut inner, &id);
            registry.revoke_user(&room.code, &id);
            client.identity.write().room = Weak::new();
            let change = if was_host {
                let deputy = pick_deputy(&inner.clients);
                Some(assign_host(&mut inner, deputy))
            } else {
                None
            };
            let empty = inner.clients.is_empty() && inner.disconnected.is_empty();
            if empty {
                inner.empty_since = Some(GoTime::now());
            }
            self.mark_dirty(&room);
            (inner.clients(), change, empty, inner.dead())
        };
        if empty {
            self.delete_room_if_empty(&room);
            return;
        }
        broadcast(
            &clients,
            MSG_TYPE_USER_LEFT,
            &pb::UserLeftPayload {
                user_id: id,
                username,
            },
        );
        if let Some(change) = change {
            deliver_host_change(self, &room, &clients, change);
        }
        if dead {
            self.close_room(&room, ROOM_CLOSED_REASON);
        }
    }
    pub(crate) async fn suggest_track(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::SuggestTrackPayload = decode(request, "Invalid suggest track payload")?;
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let track = p
            .track_info
            .ok_or_else(|| error("missing_track_info", "Track info is required"))?;
        let track = TrackRecord::new(track.into())
            .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))?;
        let _gate = room.sync_gate.lock().await;
        let id = client.id();
        // El aviso idempotente (ronda 12) se recoge dentro del lock y se
        // entrega FUERA: deliver_notice toma inner.read()/write() y
        // parking_lot no es reentrante — llamarlo con inner.write() tomado
        // interbloqueaba la sala para siempre (ronda 17).
        let (suggestion, face, host, duplicate, notice, still_pending) = {
            let mut inner = room.inner.write();
            if !inner.active(client) {
                return Err(error("not_in_room", "You are not in a room"));
            }
            if inner.state.host_id == id {
                return Ok(());
            }
            let mine: Vec<_> = inner
                .suggestions
                .values()
                .filter(|s| s.from_user_id == id)
                .cloned()
                .collect();
            if let Some(existing) = mine
                .iter()
                .find(|s| s.track.as_ref().is_some_and(|t| t.id() == track.id()))
            {
                if !client.has_feature(FeatureFlags::SUGGESTION_ACK) {
                    // Sin ACK no hay ID que confirmar: si la pista ya está en
                    // la cola (aprobada antes), se informa al autor como
                    // aprobada en lugar de devolver un error de servidor
                    // (ronda 12: «Track is already playing or queued»).
                    let already_queued = inner
                        .state
                        .current_track()
                        .is_some_and(|t| t.id() == track.id())
                        || inner.state.queue().iter().any(|t| t.id() == track.id());
                    if already_queued {
                        let notice = PendingNotice::Approved {
                            suggestion_id: existing.id.clone(),
                            track: existing.track.clone(),
                        };
                        (
                            existing.clone(),
                            inner.host_face(),
                            None,
                            true,
                            Some(notice),
                            true,
                        )
                    } else if inner.host_face() == HostFace::BitChord {
                        // Con anfitrión BitChord la pendiente se resuelve
                        // abajo (auto-aprobación o rechazo con aviso):
                        // no es un duplicado que rebotar (ronda 19).
                        (existing.clone(), HostFace::BitChord, None, true, None, true)
                    } else {
                        return Err(error(
                            "duplicate_suggestion",
                            "You already suggested this track",
                        ));
                    }
                } else {
                    // Con ACK: si la pista ya está en la cola, el host recibe la
                    // aprobación pendiente como ya resuelta — se elimina la
                    // sugerencia en lugar de dejar el banner vivo para siempre.
                    let already_queued = inner
                        .state
                        .current_track()
                        .is_some_and(|t| t.id() == track.id())
                        || inner.state.queue().iter().any(|t| t.id() == track.id());
                    let notice = if already_queued {
                        inner.suggestions.remove(&existing.id);
                        self.mark_dirty(&room);
                        Some(PendingNotice::Approved {
                            suggestion_id: existing.id.clone(),
                            track: existing.track.clone(),
                        })
                    } else {
                        None
                    };
                    let still_pending = notice.is_none();
                    (
                        existing.clone(),
                        inner.host_face(),
                        None,
                        true,
                        notice,
                        still_pending,
                    )
                }
            } else {
                if inner.suggestions.len() >= MAX_PENDING_SUGGESTIONS {
                    return Err(error("suggestions_full", "Too many pending suggestions"));
                }
                if mine.len() >= MAX_SUGGESTIONS_PER_USER {
                    return Err(error(
                        "too_many_suggestions",
                        "You have too many pending suggestions",
                    ));
                }
                let suggestion = Suggestion {
                    id: generate_id("sug"),
                    from_user_id: id.clone(),
                    from_username: client.username(),
                    track: Some(track),
                };
                inner
                    .suggestions
                    .insert(suggestion.id.clone(), suggestion.clone());
                self.mark_dirty(&room);
                let host = if inner.host_disconnected_at.is_none() {
                    inner.host.clone()
                } else {
                    None
                };
                (suggestion, inner.host_face(), host, false, None, true)
            }
        };
        if client.has_feature(FeatureFlags::SUGGESTION_ACK) {
            context.reply(
                client,
                MSG_TYPE_SUGGESTION_SUBMITTED,
                wire::encode_suggestion_submitted(&suggestion.id, suggestion.track.as_deref()),
            );
        }
        // Resolución según la cara del anfitrión (ronda 19):
        // - BitChord: sin banner ni lista — democracia auto-aprueba a la
        //   cola con aviso `approved` al autor; host-only rechaza con
        //   aviso visible. Nunca agujero negro.
        // - Mochy: queda en su lista `suggestions` para que decida.
        // - Metrolist: banner `suggestion_received` (su toggle de
        //   aprobación automática o su decisión resuelven).
        // - Sin anfitrión: pendiente hasta failover/reclaim, que resuelve.
        match face {
            HostFace::BitChord => {
                if let Some(notice) = notice
                    && !still_pending
                {
                    self.deliver_notice(&room, &id, notice);
                }
                self.resolve_suggestions_for_bc_host(&room);
            }
            HostFace::Mochy => {
                if let Some(notice) = notice {
                    self.deliver_notice(&room, &id, notice);
                }
                crate::mochy_api::broadcast_mochy_suggestions_from(self, &room);
            }
            HostFace::Metrolist => {
                if let Some(notice) = notice {
                    self.deliver_notice(&room, &id, notice);
                }
                if !duplicate && let Some(host) = host {
                    host.send_payload(
                        MSG_TYPE_SUGGESTION_RECEIVED,
                        wire::encode_suggestion_received(&suggestion),
                        0,
                    );
                }
                // El autor Mochy ve su sugerencia en la lista l2g.
                crate::mochy_api::broadcast_mochy_suggestions_from(self, &room);
            }
            HostFace::None => {
                if let Some(notice) = notice {
                    self.deliver_notice(&room, &id, notice);
                }
                crate::mochy_api::broadcast_mochy_suggestions_from(self, &room);
            }
        }
        Ok(())
    }
    pub(crate) async fn approve_suggestion(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::ApproveSuggestionPayload =
            decode(request, "Invalid approve suggestion payload")?;
        if p.suggestion_id.is_empty() {
            return Err(error("missing_suggestion_id", "Suggestion ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (suggestion, payload, clients, already) = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can approve suggestions"));
            }
            let mut suggestion = inner
                .suggestions
                .get(&p.suggestion_id)
                .cloned()
                .ok_or_else(|| error("suggestion_not_found", "Suggestion not found"))?;
            // Pista ya sonando o en cola: idempotente (ronda 12) — se
            // limpia el registro y se notifica al autor como aprobada en
            // vez de dejar el banner vivo para siempre.
            let (payload, already) =
                apply_suggestion_approval(&mut inner, &mut suggestion, self.now_ms())?;
            inner.suggestions.remove(&p.suggestion_id);
            self.mark_dirty(&room);
            (suggestion, payload, inner.clients(), already)
        };
        if !already {
            broadcast_playback(&clients, &payload);
        }
        // Todas las caras se enteran en el acto (ronda 19): BitChord
        // `state`+`queue`, Mochy `suggestions` refrescada + `state`
        // también en la rama idempotente (antes su lista quedaba rancia
        // y el estado no llegaba tras aprobar).
        crate::bitchord_api::notify_bc_state_and_queue_sync(&room, self.now_ms());
        crate::mochy_api::broadcast_mochy_suggestions_from(self, &room);
        crate::mochy_api::broadcast_mochy_state_from(self, &room);
        crate::mochy_api::broadcast_mochy_next_from(self, &room);
        self.deliver_notice(
            &room,
            &suggestion.from_user_id,
            PendingNotice::Approved {
                suggestion_id: suggestion.id,
                track: suggestion.track,
            },
        );
        Ok(())
    }
    pub(crate) async fn reject_suggestion(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::RejectSuggestionPayload = decode(request, "Invalid reject suggestion payload")?;
        if p.suggestion_id.is_empty() {
            return Err(error("missing_suggestion_id", "Suggestion ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let suggestion = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can reject suggestions"));
            }
            let suggestion = inner
                .suggestions
                .remove(&p.suggestion_id)
                .ok_or_else(|| error("suggestion_not_found", "Suggestion not found"))?;
            self.mark_dirty(&room);
            suggestion
        };
        // Lista Mochy refrescada y estado BitChord en el acto (ronda 19:
        // antes el rechazo de otro protocolo dejaba la lista rancia).
        crate::bitchord_api::notify_bc_state_and_queue_sync(&room, self.now_ms());
        crate::mochy_api::broadcast_mochy_suggestions_from(self, &room);
        crate::mochy_api::broadcast_mochy_state_from(self, &room);
        crate::mochy_api::broadcast_mochy_next_from(self, &room);
        self.deliver_notice(
            &room,
            &suggestion.from_user_id,
            PendingNotice::Rejected {
                suggestion_id: p.suggestion_id,
                reason: sanitize_string(p.reason, MAX_TRACK_TITLE_LENGTH),
            },
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests_ronda22 {
    use super::*;

    fn track(id: &str) -> Arc<TrackRecord> {
        TrackRecord::from_persisted(TrackInfo {
            id: id.into(),
            title: id.into(),
            ..TrackInfo::default()
        })
    }

    #[test]
    fn approve_idempotente_con_cola_llena_no_rebota_queue_full() {
        // Regresión ronda 22: cola a MAX_QUEUE_SIZE y la sugerencia ya
        // suena; aprobar debe ser idempotente, no `queue_full`.
        let mut inner = RoomInner::default();
        inner.state.set_current_track(Some(track("actual")));
        inner.state.set_queue(QueueRecord::new(
            (0..MAX_QUEUE_SIZE)
                .map(|i| track(&format!("t{i}")))
                .collect(),
        ));
        let mut suggestion = Suggestion {
            id: "sug_1".into(),
            from_user_id: "guest".into(),
            from_username: "Guest".into(),
            track: Some(track("actual")),
        };
        let (_payload, already) =
            apply_suggestion_approval(&mut inner, &mut suggestion, 1_000).unwrap();
        assert!(already);
        assert_eq!(inner.state.queue().len(), MAX_QUEUE_SIZE);
    }
}
