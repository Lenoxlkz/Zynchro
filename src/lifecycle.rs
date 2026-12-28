use crate::{
    client::{Client, broadcast},
    config::*,
    model::*,
    playback::policy_queue_snapshot,
    policy::policy_state,
    server::{
        AppResult, Registry, RequestContext, Room, RoomInner, Server, decode, error, generate_token,
    },
    wire::{self, DecodedRequest, pb},
};
use std::{
    collections::HashMap,
    sync::{Arc, Weak, atomic::Ordering},
};

pub(crate) struct HostChange {
    host: Option<Arc<Client>>,
    announce: Option<pb::HostChangedPayload>,
    /// hostKey Mochy rotado al cambiar de anfitrión (ronda 17): la clave
    /// anterior deja de servir y el nuevo anfitrión Mochy la recibe en un
    /// frame `host`, como en LocalRoom.
    mochy_host_key: Option<String>,
}
pub(crate) fn pick_deputy(clients: &HashMap<String, Arc<Client>>) -> Option<Arc<Client>> {
    clients
        .iter()
        .filter(|(_, c)| c.can_host())
        .min_by_key(|(id, c)| {
            let rtt = c.rtt_ms.load(Ordering::Relaxed);
            (if rtt <= 0 { UNKNOWN_RTT_MS } else { rtt }, id.as_str())
        })
        .map(|(_, c)| c.clone())
}
pub(crate) fn assign_host(inner: &mut RoomInner, host: Option<Arc<Client>>) -> HostChange {
    let previous = inner.state.host_id.clone();
    let id = host.as_ref().map_or_else(String::new, |c| c.id());
    inner.host = host.clone();
    inner.host_disconnected_at = None;
    inner.last_host_sequence = 0;
    inner.state.host_id = id.clone();
    for user in &mut inner.state.users {
        user.is_host = !id.is_empty() && user.user_id == id;
    }
    let announce = host
        .as_ref()
        .filter(|_| id != previous)
        .map(|c| pb::HostChangedPayload {
            new_host_id: id.clone(),
            new_host_name: c.username(),
        });
    // Rotación de hostKey Mochy en todo cambio real de anfitrión
    // (transfer, failover, leave, expiración): sin esto el anfitrión
    // anterior reconectaba con su clave vieja y entraba COMO el nuevo.
    let mochy_host_key = if !id.is_empty() && id != previous {
        let host_is_mochy = host.as_ref().is_some_and(|c| c.is_mochy());
        if inner.mochy.is_none() && host_is_mochy {
            // Sala nacida en otro protocolo con anfitrión Mochy por
            // transferencia/failover: se crea la extensión para que tenga
            // hostKey con el que reclamar su asiento al reconectar.
            inner.mochy = Some(crate::mochy_api::MochyRoomExt {
                size: 4,
                seats: vec![None; 4],
                ..crate::mochy_api::MochyRoomExt::default()
            });
        }
        inner.mochy.as_mut().map(|ext| {
            ext.host_key = generate_token();
            ext.host_key.clone()
        })
    } else {
        None
    };
    HostChange {
        host,
        announce,
        mochy_host_key,
    }
}
/// Entrega un cambio de anfitrión con el `sync_gate` retenido: anuncio
/// `host_changed`, hostKey rotado al nuevo anfitrión Mochy y resolución
/// de joins/sugerencias pendientes según su cara (ronda 19 — antes se
/// le enviaban `join_request`/`suggestion_received` Protobuf también a
/// un anfitrión BitChord/Mochy, que no puede responderlos, y quedaban
/// atascados; ver `Server::resolve_pending_for_host`).
pub(crate) fn deliver_host_change(
    server: &Server,
    room: &Arc<Room>,
    clients: &[Arc<Client>],
    change: HostChange,
) {
    if let Some(announce) = change.announce {
        broadcast(clients, MSG_TYPE_HOST_CHANGED, &announce);
    }
    if let Some(host) = &change.host
        && host.is_mochy()
        && let Some(host_key) = change.mochy_host_key
    {
        crate::mochy_api::mochy_enqueue_json(
            host,
            &serde_json::json!({ "t": "host", "hostKey": host_key }),
        );
    }
    if change.host.is_some() {
        server.resolve_pending_for_host(room);
    }
}
pub(crate) fn remove_user_data(inner: &mut RoomInner, id: &str) {
    // Limpieza Mochy en leave/kick/expiración (ronda 20): asiento,
    // avatar/handle, posición y pendiente de barrera fuera.
    if let Some(ext) = &mut inner.mochy {
        ext.forget_member(id);
    }
    inner.bc.members_meta.remove(id);
    inner.notices.remove(id);
    inner
        .suggestions
        .retain(|_, suggestion| suggestion.from_user_id != id);
    if inner.owner_id == id {
        inner.owner_id.clear();
    }
    inner.state.users.retain(|user| user.user_id != id);
}
pub(crate) fn send_notice(client: &Client, notice: &PendingNotice) -> bool {
    // Ronda 19: el aviso se traduce a la cara del autor. Antes salía
    // siempre Protobuf y un autor BitChord/Mochy nunca lo veía (su runner
    // descarta tramas binarias): la sugerencia se aprobaba/rechazaba en
    // silencio para él.
    match notice {
        PendingNotice::Approved {
            suggestion_id,
            track,
        } => {
            if client.is_bitchord() {
                let title = track
                    .as_ref()
                    .map(|t| t.info().title.clone())
                    .unwrap_or_default();
                crate::bitchord_api::bc_send_suggestion_notice(
                    client,
                    true,
                    suggestion_id,
                    &title,
                    "",
                    crate::server::wall_ms(),
                )
            } else if client.is_mochy() {
                crate::mochy_api::mochy_send_suggestion_notice(client, true, suggestion_id, "")
            } else {
                client.send_payload(
                    MSG_TYPE_SUGGESTION_APPROVED,
                    wire::encode_suggestion_approved(suggestion_id, track.as_deref()),
                    0,
                )
            }
        }
        PendingNotice::Rejected {
            suggestion_id,
            reason,
        } => {
            if client.is_bitchord() {
                crate::bitchord_api::bc_send_suggestion_notice(
                    client,
                    false,
                    suggestion_id,
                    "",
                    reason,
                    crate::server::wall_ms(),
                )
            } else if client.is_mochy() {
                crate::mochy_api::mochy_send_suggestion_notice(client, false, suggestion_id, reason)
            } else {
                client.send(
                    MSG_TYPE_SUGGESTION_REJECTED,
                    &pb::SuggestionRejectedPayload {
                        suggestion_id: suggestion_id.clone(),
                        reason: reason.clone(),
                    },
                    0,
                )
            }
        }
    }
}
struct SessionClaim<'a> {
    server: &'a Server,
    token: String,
    session: Session,
    consumed: bool,
}
impl Drop for SessionClaim<'_> {
    fn drop(&mut self) {
        if !self.consumed
            && let Some(session) = self.server.registry.write().sessions.get_mut(&self.token)
            && session.disconnect_at == self.session.disconnect_at
            && session.user_id == self.session.user_id
        {
            session.claimed = false;
        }
    }
}
impl Server {
    pub(crate) fn deliver_notice(&self, room: &Room, id: &str, notice: PendingNotice) {
        let target = room
            .inner
            .read()
            .clients
            .get(id)
            .filter(|c| !c.is_closed())
            .cloned();
        if target.is_some_and(|target| send_notice(&target, &notice)) {
            return;
        }
        let mut inner = room.inner.write();
        if inner.disconnected.contains_key(id)
            || inner.clients.get(id).is_some_and(|c| c.is_closed())
        {
            let notices = inner.notices.entry(id.into()).or_default();
            if notices.len() < MAX_SUGGESTIONS_PER_USER {
                notices.push(notice);
                self.mark_dirty(room);
            }
        }
    }
    pub(crate) async fn remove_pending_join(&self, client: &Arc<Client>) {
        let Some(room) = client.pending_room() else {
            return;
        };
        let _gate = room.sync_gate.lock().await;
        let mut inner = room.inner.write();
        let id = client.id();
        if inner
            .pending_joins
            .get(&id)
            .is_some_and(|c| Arc::ptr_eq(c, client))
        {
            inner.pending_joins.remove(&id);
        }
        client.identity.write().pending = Weak::new();
    }
    pub async fn remove_client(&self, client: &Arc<Client>) {
        client.close(0, "");
        // Espectador Mochy: fuera de la lista de broadcasts (ronda 20).
        if client.is_mochy_spectator() {
            if let Some(room) = client.room() {
                let mut inner = room.inner.write();
                if let Some(ext) = &mut inner.mochy {
                    ext.spectators
                        .retain(|w| w.upgrade().is_some_and(|c| !Arc::ptr_eq(&c, client)));
                }
            }
            client.mark_mochy_spectator(false);
            client.identity.write().room = Weak::new();
        }
        if client.room().is_none() {
            self.remove_pending_join(client).await;
        }
        if let Some(room) = client.room() {
            let _gate = room.sync_gate.lock().await;
            self.disconnect_locked(client, &room);
        }
        self.registry.write().clients.remove(&client.connection_id);
        self.clients_changed.notify_waiters();
    }
    pub(crate) fn disconnect_locked(&self, client: &Arc<Client>, room: &Arc<Room>) {
        let id = client.id();
        let username = client.username();
        let token = {
            let mut identity = client.identity.write();
            if identity.token.is_empty() {
                identity.token = generate_token();
            }
            identity.token.clone()
        };
        let clients = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            if !registry.registered(room) || !inner.active(client) {
                client.identity.write().room = Weak::new();
                return;
            }
            let was_host = inner.host.as_ref().is_some_and(|c| Arc::ptr_eq(c, client));
            let now = GoTime::now();
            let session = Session {
                user_id: id.clone(),
                username: username.clone(),
                room_code: room.code.clone(),
                is_host: was_host,
                disconnect_at: now,
                face: client.session_face().to_owned(),
                claimed: false,
            };
            inner.clients.remove(&id);
            // Desconexión en plena barrera: su ready ya no bloquea el
            // arranque del resto (ronda 20). Asiento/avatar quedan para
            // el rejoin dentro de la gracia; la posición no.
            if let Some(ext) = &mut inner.mochy {
                ext.pending_ready.remove(&id);
                ext.positions.remove(&id);
            }
            inner.disconnected.insert(id.clone(), session.clone());
            for user in &mut inner.state.users {
                if user.user_id == id {
                    user.is_connected = false;
                    break;
                }
            }
            if was_host {
                inner.host = None;
                inner.host_disconnected_at = Some(now);
            }
            inner.empty_since = None;
            registry.active_tokens.remove(&token);
            registry.sessions.insert(token.clone(), session);
            registry.index_token(&room.code, &id, &token);
            client.identity.write().room = Weak::new();
            self.mark_dirty(room);
            inner.clients()
        };
        broadcast(
            &clients,
            MSG_TYPE_USER_DISCONNECTED,
            &pb::UserDisconnectedPayload {
                user_id: id,
                username,
            },
        );
    }
    fn claim_session(&self, token: &str) -> AppResult<SessionClaim<'_>> {
        let mut registry = self.registry.write();
        let grace = {
            let session = registry
                .sessions
                .get(token)
                .filter(|s| !s.claimed)
                .ok_or_else(|| error("session_not_found", "Session not found or expired"))?;
            let owner_or_host = session.is_host
                || registry.rooms.get(&session.room_code).is_some_and(|room| {
                    let inner = room.inner.read();
                    inner.owner_id == session.user_id || inner.state.host_id == session.user_id
                });
            session_grace(session, owner_or_host)
        };
        let session = registry
            .sessions
            .get_mut(token)
            .filter(|s| !s.claimed)
            .ok_or_else(|| error("session_not_found", "Session not found or expired"))?;
        if (GoTime::now().0 - session.disconnect_at.0).whole_nanoseconds()
            > grace.as_nanos() as i128
        {
            return Err(error("session_expired", "Session has expired"));
        }
        session.claimed = true;
        Ok(SessionClaim {
            server: self,
            token: token.into(),
            session: session.clone(),
            consumed: false,
        })
    }
    async fn replace_live_session(&self, client: &Arc<Client>, token: &str) -> AppResult {
        let old = self
            .registry
            .read()
            .active_tokens
            .get(token)
            .filter(|c| !Arc::ptr_eq(c, client))
            .cloned();
        let Some(old) = old else {
            return Ok(());
        };
        let Some(room) = old.room() else {
            return Ok(());
        };
        let _gate = room.sync_gate.lock().await;
        {
            let inner = room.inner.read();
            if !inner.active(&old) || old.identity.read().token != token {
                return Ok(());
            }
            let id = old.id();
            if (inner.state.host_id == id || inner.owner_id == id)
                && client.tier != crate::policy::UaTier::Allow
            {
                return Err(error(
                    "host_not_allowed",
                    "This client is not allowed to host rooms",
                ));
            }
        }
        old.hard_close();
        self.disconnect_locked(&old, &room);
        Ok(())
    }
    pub(crate) async fn reconnect(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::ReconnectPayload = decode(request, "Invalid reconnect payload")?;
        if p.session_token.is_empty() {
            return Err(error("missing_session_token", "Session token is required"));
        }
        if client.room().is_some() {
            return Err(error(
                "already_in_room",
                "Leave the current room before reconnecting",
            ));
        }
        if client.pending_room().is_some() {
            return Err(error(
                "already_pending",
                "Cancel the pending join request before reconnecting",
            ));
        }
        let mut claim = match self.claim_session(&p.session_token) {
            Ok(claim) => claim,
            Err(failure) if failure.code == "session_not_found" => {
                self.replace_live_session(client, &p.session_token).await?;
                self.claim_session(&p.session_token)?
            }
            Err(failure) => return Err(failure),
        };
        let session = claim.session.clone();
        let room = self.registry.read().rooms.get(&session.room_code).cloned();
        let Some(room) = room else {
            self.registry.write().sessions.remove(&p.session_token);
            return Err(error("room_not_found", "Room no longer exists"));
        };
        let _gate = room.sync_gate.lock().await;
        let (state, is_host, change, notices, others, dead) = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            let valid = registry.registered(&room)
                && registry.sessions.get(&p.session_token).is_some_and(|s| {
                    s.claimed
                        && s.user_id == session.user_id
                        && s.disconnect_at == session.disconnect_at
                })
                && inner
                    .disconnected
                    .get(&session.user_id)
                    .is_some_and(|s| s.disconnect_at == session.disconnect_at)
                && !inner.clients.contains_key(&session.user_id);
            if !valid {
                return Err(error(
                    "session_not_found",
                    "Session is no longer reconnectable",
                ));
            }
            let reclaim =
                inner.state.host_id == session.user_id || inner.owner_id == session.user_id;
            if reclaim && client.tier != crate::policy::UaTier::Allow {
                return Err(error(
                    "host_not_allowed",
                    "This client is not allowed to host rooms",
                ));
            }
            {
                let mut identity = client.identity.write();
                identity.affiliation_started = true;
                if identity.room.upgrade().is_some() {
                    return Err(error(
                        "already_in_room",
                        "Leave the current room before reconnecting",
                    ));
                }
                identity.room = Arc::downgrade(&room);
                identity.id = session.user_id.clone();
                identity.username = session.username.clone();
                identity.token = p.session_token.clone();
            }
            registry.sessions.remove(&p.session_token);
            registry
                .active_tokens
                .insert(p.session_token.clone(), client.clone());
            registry.index_token(&room.code, &session.user_id, &p.session_token);
            claim.consumed = true;
            inner
                .clients
                .insert(session.user_id.clone(), client.clone());
            inner.disconnected.remove(&session.user_id);
            inner.empty_since = None;
            for user in &mut inner.state.users {
                if user.user_id == session.user_id {
                    user.is_connected = true;
                    break;
                }
            }
            let change = if client.can_host()
                && (reclaim || (inner.host.is_none() && inner.state.host_id.is_empty()))
            {
                let change = assign_host(&mut inner, Some(client.clone()));
                if inner.owner_id == session.user_id {
                    inner.owner_id.clear();
                }
                Some(change)
            } else {
                None
            };
            let state = inner.state.live_snapshot(self.now_ms());
            let is_host = inner.is_host(client);
            let dead = inner.dead();
            let notices = inner.notices.remove(&session.user_id).unwrap_or_default();
            let others = inner
                .clients()
                .into_iter()
                .filter(|c| !Arc::ptr_eq(c, client))
                .collect::<Vec<_>>();
            self.mark_dirty(&room);
            (state, is_host, change, notices, others, dead)
        };
        let rewritten = policy_state(&state, client.tier, &client.policy.advert_title);
        context.reply(
            client,
            MSG_TYPE_RECONNECTED,
            wire::encode_reconnected(&room.code, &session.user_id, Some(&rewritten), is_host),
        );
        policy_queue_snapshot(client, &state);
        for (index, notice) in notices.iter().enumerate() {
            if !send_notice(client, notice) {
                let mut inner = room.inner.write();
                let mut unsent = notices[index..].to_vec();
                unsent.extend(inner.notices.remove(&session.user_id).unwrap_or_default());
                unsent.truncate(MAX_SUGGESTIONS_PER_USER);
                inner.notices.insert(session.user_id.clone(), unsent);
                self.mark_dirty(&room);
                break;
            }
        }
        broadcast(
            &others,
            MSG_TYPE_USER_RECONNECTED,
            &pb::UserReconnectedPayload {
                user_id: session.user_id,
                username: session.username,
            },
        );
        if let Some(change) = change {
            deliver_host_change(self, &room, &others, change);
        }
        if dead {
            self.close_room(&room, ROOM_CLOSED_REASON);
        }
        Ok(())
    }
    pub(crate) fn delete_room_if_empty(&self, room: &Arc<Room>) -> bool {
        let pending = {
            let mut registry = self.registry.write();
            if !registry.registered(room) {
                return false;
            }
            let mut inner = room.inner.write();
            if !inner.clients.is_empty() || !inner.disconnected.is_empty() {
                return false;
            }
            let pending = std::mem::take(&mut inner.pending_joins)
                .into_values()
                .collect::<Vec<_>>();
            registry.rooms.remove(&room.code);
            revoke_room(&mut registry, &room.code);
            self.mark_removed(room);
            pending
        };
        for client in pending {
            client.send(
                MSG_TYPE_JOIN_REJECTED,
                &pb::JoinRejectedPayload {
                    reason: ROOM_UNAVAILABLE_REASON.into(),
                },
                0,
            );
            client.identity.write().pending = Weak::new();
        }
        true
    }
    pub(crate) fn close_room(&self, room: &Arc<Room>, reason: &str) {
        let (members, pending) = {
            let mut registry = self.registry.write();
            if !registry.registered(room) {
                return;
            }
            let mut inner = room.inner.write();
            registry.rooms.remove(&room.code);
            revoke_room(&mut registry, &room.code);
            let members = std::mem::take(&mut inner.clients)
                .into_values()
                .collect::<Vec<_>>();
            let pending = std::mem::take(&mut inner.pending_joins)
                .into_values()
                .collect::<Vec<_>>();
            inner.disconnected.clear();
            inner.host = None;
            self.mark_removed(room);
            (members, pending)
        };
        for client in members {
            // Bye traducido a cada cara (ronda 20): Mochy/BitChord no
            // leen el kicked Protobuf.
            if client.is_mochy() {
                crate::mochy_api::mochy_enqueue_json(
                    &client,
                    &serde_json::json!({ "t": "bye", "reason": reason }),
                );
            } else if client.is_bitchord() {
                crate::bitchord_api::bc_enqueue_bye(&client, reason, reason);
            } else {
                client.send(
                    MSG_TYPE_KICKED,
                    &pb::KickedPayload {
                        reason: reason.into(),
                    },
                    0,
                );
            }
            client.identity.write().room = Weak::new();
        }
        for client in pending {
            client.send(
                MSG_TYPE_JOIN_REJECTED,
                &pb::JoinRejectedPayload {
                    reason: reason.into(),
                },
                0,
            );
            client.identity.write().pending = Weak::new();
        }
    }
    pub async fn failover_hosts_once(&self, now: GoTime) {
        let rooms = self
            .registry
            .read()
            .rooms
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for room in rooms {
            let due = {
                let inner = room.inner.read();
                !inner.state.host_id.is_empty()
                    && inner.host_disconnected_at.is_some_and(|at| {
                        (now.0 - at.0).whole_nanoseconds()
                            >= HOST_FAILOVER_TIMEOUT.as_nanos() as i128
                    })
            };
            if !due {
                continue;
            }
            let _gate = room.sync_gate.lock().await;
            let change = {
                let registry = self.registry.read();
                if !registry.registered(&room) {
                    continue;
                }
                let mut inner = room.inner.write();
                if inner.state.host_id.is_empty()
                    || inner.host_disconnected_at.is_none_or(|at| {
                        (now.0 - at.0).whole_nanoseconds()
                            < HOST_FAILOVER_TIMEOUT.as_nanos() as i128
                    })
                {
                    continue;
                }
                let Some(deputy) = pick_deputy(&inner.clients) else {
                    continue;
                };
                if inner.owner_id.is_empty() {
                    inner.owner_id = inner.state.host_id.clone();
                }
                let change = assign_host(&mut inner, Some(deputy));
                self.mark_dirty(&room);
                (inner.clients(), change)
            };
            deliver_host_change(self, &room, &change.0, change.1);
        }
    }
    pub async fn cleanup_expired_sessions_once(&self, now: GoTime) {
        let expired = {
            let mut registry = self.registry.write();
            let tokens = registry
                .sessions
                .iter()
                .filter(|(_, s)| {
                    let owner_or_host = s.is_host
                        || registry.rooms.get(&s.room_code).is_some_and(|room| {
                            let inner = room.inner.read();
                            inner.owner_id == s.user_id || inner.state.host_id == s.user_id
                        });
                    (now.0 - s.disconnect_at.0).whole_nanoseconds()
                        > session_grace(s, owner_or_host).as_nanos() as i128
                })
                .map(|(token, _)| token.clone())
                .collect::<Vec<_>>();
            tokens
                .into_iter()
                .filter_map(|token| registry.sessions.remove(&token).map(|s| (token, s)))
                .collect::<Vec<_>>()
        };
        for (token, session) in expired {
            let room = self.registry.read().rooms.get(&session.room_code).cloned();
            let Some(room) = room else {
                let mut registry = self.registry.write();
                // No desindexar un reconnect posterior con el mismo token
                // (ronda 21): si volvió a conectarse o a desconectarse,
                // el índice es de la sesión nueva, no de esta expirada.
                if !registry.active_tokens.contains_key(&token)
                    && !registry.sessions.contains_key(&token)
                {
                    unindex_token(&mut registry, &session, &token);
                }
                continue;
            };
            let _gate = room.sync_gate.lock().await;
            let outcome = {
                let mut registry = self.registry.write();
                if !registry.active_tokens.contains_key(&token)
                    && !registry.sessions.contains_key(&token)
                {
                    unindex_token(&mut registry, &session, &token);
                }
                if !registry.registered(&room) {
                    continue;
                }
                let mut inner = room.inner.write();
                // Token expiry is persisted even when a newer disconnect now owns the seat.
                self.mark_dirty(&room);
                if !inner
                    .disconnected
                    .get(&session.user_id)
                    .is_some_and(|s| s.disconnect_at == session.disconnect_at)
                {
                    continue;
                }
                inner.disconnected.remove(&session.user_id);
                remove_user_data(&mut inner, &session.user_id);
                let change = if inner.state.host_id == session.user_id {
                    let deputy = pick_deputy(&inner.clients);
                    Some(assign_host(&mut inner, deputy))
                } else {
                    None
                };
                let delete = inner.clients.is_empty()
                    && inner.disconnected.is_empty()
                    && self.started.elapsed() > MIN_ROOM_RETENTION_AFTER_RESTART;
                (inner.clients(), change, delete, inner.dead())
            };
            if outcome.2 {
                self.delete_room_if_empty(&room);
                continue;
            }
            broadcast(
                &outcome.0,
                MSG_TYPE_USER_LEFT,
                &pb::UserLeftPayload {
                    user_id: session.user_id,
                    username: session.username,
                },
            );
            if let Some(change) = outcome.1 {
                deliver_host_change(self, &room, &outcome.0, change);
            }
            if outcome.3 {
                self.close_room(&room, ROOM_CLOSED_REASON);
            }
        }
    }
    pub async fn cleanup_empty_rooms_once(&self, now: GoTime) {
        let rooms = self
            .registry
            .read()
            .rooms
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for room in rooms {
            let _gate = room.sync_gate.lock().await;
            let delete = {
                let mut inner = room.inner.write();
                if !inner.clients.is_empty() || !inner.disconnected.is_empty() {
                    continue;
                }
                match inner.empty_since {
                    None => {
                        inner.empty_since = Some(now);
                        false
                    }
                    Some(at) => {
                        (now.0 - at.0).whole_nanoseconds()
                            > EMPTY_ROOM_CLEANUP_TIMEOUT.as_nanos() as i128
                            && self.started.elapsed() > MIN_ROOM_RETENTION_AFTER_RESTART
                    }
                }
            };
            if delete {
                self.delete_room_if_empty(&room);
            }
        }
    }
    /// Libera asientos REST (BitChord) que nunca abrieron su WebSocket
    /// tras `REST_SEAT_TTL`: leave del núcleo (revoca token, transfiere
    /// host si hace falta y borra la sala si queda vacía). Sin esto una
    /// sala creada por REST y abandonada vivía para siempre.
    pub async fn cleanup_rest_seats_once(&self, now: std::time::Instant) {
        let rooms = self
            .registry
            .read()
            .rooms
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for room in rooms {
            let expired: Vec<Arc<Client>> = {
                let inner = room.inner.read();
                inner
                    .clients()
                    .into_iter()
                    .filter(|c| c.rest_seat_expired(now, REST_SEAT_TTL))
                    .collect()
            };
            for client in expired {
                // Revalidar bajo el gate vía leave_room: si abrió el socket
                // entretanto, `framed` ya es true y no expira.
                if client.rest_seat_expired(std::time::Instant::now(), REST_SEAT_TTL)
                    || client.rest_seat_expired(now, REST_SEAT_TTL)
                {
                    if client.framed.load(Ordering::Relaxed) {
                        continue;
                    }
                    self.leave_room(&client).await;
                    self.remove_client(&client).await;
                }
            }
        }
    }
    /// Expira joins pendientes viejos (ronda 26): rechazo visible en
    /// la cara del solicitante, token revocado y hueco liberado.
    pub async fn expire_pending_joins_once(&self, now: std::time::Instant) {
        let rooms = self
            .registry
            .read()
            .rooms
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for room in rooms {
            let expired: Vec<(String, Arc<Client>)> = {
                let mut inner = room.inner.write();
                // Prune de marcas sin pendiente (aprobados/rechazados).
                let live: std::collections::HashSet<String> =
                    inner.pending_joins.keys().cloned().collect();
                inner.pending_since.retain(|id, _| live.contains(id));
                let ids: Vec<String> = inner
                    .pending_since
                    .iter()
                    .filter(|(_, since)| now.duration_since(**since) >= PENDING_JOIN_TTL)
                    .map(|(id, _)| id.clone())
                    .collect();
                ids.into_iter()
                    .filter_map(|id| {
                        inner.pending_since.remove(&id);
                        inner.pending_joins.remove(&id).map(|c| (id, c))
                    })
                    .collect()
            };
            for (id, client) in expired {
                client.send(
                    MSG_TYPE_JOIN_REJECTED,
                    &pb::JoinRejectedPayload {
                        reason: "Join request expired".into(),
                    },
                    0,
                );
                if client.is_bitchord() {
                    crate::bitchord_api::bc_enqueue_bye(
                        &client,
                        "join_rejected",
                        "Join request expired.",
                    );
                }
                if client.is_mochy() {
                    crate::mochy_api::mochy_enqueue_error(&client, "join_rejected", Some("hello"));
                }
                client.identity.write().pending = Weak::new();
                client.close(4003, "join_rejected");
                self.registry.write().revoke_user(&room.code, &id);
            }
        }
    }
    pub fn spawn_background(self: &Arc<Self>) -> Vec<tokio::task::JoinHandle<()>> {
        [0u8, 1, 2, 3, 4]
            .into_iter()
            .map(|worker| {
                let server = self.clone();
                tokio::spawn(async move {
                    let period = match worker {
                        0 => STATE_FLUSH_INTERVAL,
                        1 => HOST_FAILOVER_CHECK_INTERVAL,
                        2 => SESSION_CLEANUP_INTERVAL,
                        3 => EMPTY_ROOM_CLEANUP_INTERVAL,
                        // Heartbeat `state` cada 5 s a los sockets BitChord.
                        _ => crate::bitchord_api::BC_HEARTBEAT_INTERVAL,
                    };
                    let start = tokio::time::Instant::now()
                        + if worker == 3 {
                            EMPTY_ROOM_CLEANUP_TIMEOUT + period
                        } else {
                            period
                        };
                    let mut interval = tokio::time::interval_at(start, period);
                    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        let stop = server.stopped.notified();
                        tokio::pin!(stop);
                        stop.as_mut().enable();
                        if server.workers_stopped.load(Ordering::Acquire) {
                            break;
                        }
                        tokio::select! { biased; _ = &mut stop => break, _ = interval.tick() => {} }
                        match worker {
                            0 => {
                                if let Err(failure) = server.flush_state(false).await {
                                    tracing::error!(%failure, "State flush failed");
                                }
                            }
                            1 => {
                                server
                                    .cleanup_rest_seats_once(std::time::Instant::now())
                                    .await;
                                server.failover_hosts_once(GoTime::now()).await;
                                server
                                    .expire_pending_joins_once(std::time::Instant::now())
                                    .await;
                            }
                            2 => server.cleanup_expired_sessions_once(GoTime::now()).await,
                            3 => server.cleanup_empty_rooms_once(GoTime::now()).await,
                            _ => crate::bitchord_api::heartbeat_once(&server),
                        }
                    }
                })
            })
            .collect()
    }
}
/// Gracia de reconexión según la cara que estuvo conectada (ronda 21):
/// BitChord 45 s, Mochy invitado 30 s / anfitrión (o dueño en failover)
/// 60 s, núcleo/Metrolist y asientos REST sin socket 15 min. El
/// failover de anfitrión sigue a los 30 s: la gracia larga del dueño
/// solo conserva su derecho a reclamar, no bloquea al suplente.
pub(crate) fn session_grace(session: &Session, owner_or_host: bool) -> std::time::Duration {
    match session.face.as_str() {
        "bitchord" => BITCHORD_DISCONNECT_GRACE,
        "mochy" if owner_or_host => MOCHY_HOST_DISCONNECT_GRACE,
        "mochy" => MOCHY_GUEST_DISCONNECT_GRACE,
        _ => RECONNECT_GRACE_PERIOD,
    }
}
fn revoke_room(registry: &mut Registry, code: &str) {
    let users = registry
        .user_tokens
        .keys()
        .filter(|(room, _)| room == code)
        .map(|(_, user)| user.clone())
        .collect::<Vec<_>>();
    for user in users {
        registry.revoke_user(code, &user);
    }
}
fn unindex_token(registry: &mut Registry, session: &Session, token: &str) {
    if let Some(tokens) = registry.room_tokens.get_mut(&session.room_code) {
        tokens.remove(token);
        if tokens.is_empty() {
            registry.room_tokens.remove(&session.room_code);
        }
    }
    let key = (session.room_code.clone(), session.user_id.clone());
    if let Some(tokens) = registry.user_tokens.get_mut(&key) {
        tokens.remove(token);
        if tokens.is_empty() {
            registry.user_tokens.remove(&key);
        }
    }
}
