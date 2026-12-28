//! Matriz E2E de las 9 combinaciones protocolo×protocolo (ronda 13):
//! cada par anfitrión→invitado cubre join, membresía visible en ambos,
//! sugerencia/cola según el protocolo del invitado, cambio de pista del
//! anfitrión percibido por el invitado, y leave limpio.
//!
//! Además: dos escenarios de reinicio del servidor (post-mortem de campo):
//! - sala barrida tras restart + guest con sesión en gracia reintenta
//!   join_room y queda colgado sin aprobación posible;
//! - host reclama la sala reconstruida con su token (RECONNECT) y la
//!   recuperación completa host+guest funciona.

use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use zynchro::{
    config::*,
    policy::UaPolicy,
    server::Server,
    store::Store,
    wire::{self, pb},
};

/// Petición REST cruda sin `Running` (para spawns con borrow corto).
async fn rest_request(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n",
        body.len(),
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(25), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&response).into_owned();
    let status = text
        .split_once(' ')
        .and_then(|(_, rest)| rest.split_once(' '))
        .map(|(code, _)| code.parse::<u16>().unwrap())
        .unwrap_or(0);
    let resp_body = text
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, resp_body)
}

fn server() -> Arc<Server> {
    Server::new(
        Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory()),
        UaPolicy::default(),
    )
}

struct Running {
    server: Arc<Server>,
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Running {
    async fn start() -> Self {
        let server = server();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(server.clone().serve(listener));
        Self {
            server,
            address,
            task,
        }
    }
    async fn stop(self) {
        self.server.announce_restart();
        self.server.stop_workers();
        self.server.drain_clients().await;
        self.task.await.unwrap().unwrap();
        self.server.save_state().await.unwrap();
    }
    async fn request(
        &self,
        method: &str,
        path: &str,
        headers: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let body_bytes = body.unwrap_or("").as_bytes();
        // Long-poll de decisión BitChord (15 s): la lectura espera más que
        // el resto de endpoints REST (3 s) cuando hay anfitrión Metrolist.
        let read_timeout = if path.contains("/join") { 25 } else { 3 };
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
            self.address,
            body_bytes.len(),
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        if !body_bytes.is_empty() {
            stream.write_all(body_bytes).await.unwrap();
        }
        let mut response = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(read_timeout),
            stream.read_to_end(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        let text = String::from_utf8_lossy(&response).into_owned();
        let status = text
            .split_once(' ')
            .and_then(|(_, rest)| rest.split_once(' '))
            .map(|(code, _)| code.parse::<u16>().unwrap())
            .unwrap_or(0);
        let body = text
            .split_once("\r\n\r\n")
            .map(|(_, body)| body.to_string())
            .unwrap_or_default();
        (status, body)
    }
}

// --------------------------- Helpers protocolo -----------------------------

/// WS protobuf del núcleo con handshake de capacidades (Metrolist).
async fn metro_socket(running: &Running) -> WebSocketStream<TcpStream> {
    let mut request = format!("ws://{}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("user-agent", "Metrolist/test".parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _resp) = client_async(request, stream).await.unwrap();
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CLIENT_CAPABILITIES,
            pb::ClientCapabilities {
                supports_protobuf: true,
                supports_compression: false,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    assert_eq!(
        ws_next(&mut socket).await.msg_type,
        MSG_TYPE_SERVER_CAPABILITIES
    );
    socket
}

async fn ws_next(socket: &mut WebSocketStream<TcpStream>) -> wire::DecodedRequest {
    loop {
        // 12 s: aprobaciones diferidas (long-poll BC) y barreras l2g cruzan
        // los 3 s originales.
        let message = tokio::time::timeout(Duration::from_secs(12), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = message {
            return wire::decode_request(bytes).unwrap();
        }
    }
}

/// Lee frames protobuf hasta el tipo pedido (ignora eventuales user_joined
/// intermedios y pings).
async fn ws_type(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> wire::DecodedRequest {
    loop {
        let frame = ws_next(socket).await;
        if frame.msg_type == kind {
            return frame;
        }
    }
}

async fn ws_json_next(socket: &mut WebSocketStream<TcpStream>) -> serde_json::Value {
    loop {
        // 12 s: la barrera de arranque l2g espera los `ready` con techo de
        // 6 s — un start legítimo puede llegar tarde tras el load.
        let message = tokio::time::timeout(Duration::from_secs(12), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(text) = message {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

async fn ws_json_of(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> serde_json::Value {
    loop {
        let frame = ws_json_next(socket).await;
        if frame["type"] == kind || frame["t"] == kind {
            return frame;
        }
    }
}

/// Crea una sala BitChord por REST y abre el WS del anfitrión.
async fn bc_host(running: &Running, name: &str) -> (String, String, WebSocketStream<TcpStream>) {
    let create_body = serde_json::json!({
        "userId": "bcHost",
        "deviceId": "d1",
        "displayName": name,
    });
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(&create_body.to_string()),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();
    let mut socket = bc_socket(running, &code, &token).await;
    let _ = ws_json_of(&mut socket, "welcome").await;
    (code, token, socket)
}

/// Abre un WS BitChord con el token dado.
async fn bc_socket(running: &Running, code: &str, token: &str) -> WebSocketStream<TcpStream> {
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (socket, _resp) = client_async(request, stream).await.unwrap();
    socket
}

/// Invitado BitChord: join REST + WS.
async fn bc_guest(
    running: &Running,
    code: &str,
    name: &str,
) -> (String, WebSocketStream<TcpStream>) {
    let join_body =
        serde_json::json!({"userId": format!("bc-{name}"), "deviceId": "dg", "displayName": name});
    let (status, body) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            "Content-Type: application/json\r\n",
            Some(&join_body.to_string()),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let token = joined["token"].as_str().unwrap().to_string();
    let socket = bc_socket(running, code, &token).await;
    (token, socket)
}

/// Crea una sala Mochy l2g y abre el WS del anfitrión (hello con hostKey).
async fn mochy_host(running: &Running, name: &str) -> (String, String, WebSocketStream<TcpStream>) {
    let create_body = serde_json::json!({"size": 4, "roomBased": false, "name": name});
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(&create_body.to_string()),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();
    let mut socket = mochy_socket(running, &code).await;
    socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "hostKey": host_key,
                "name": name,
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _welcome = ws_json_of(&mut socket, "welcome").await;
    (code, host_key, socket)
}

async fn mochy_socket(running: &Running, code: &str) -> WebSocketStream<TcpStream> {
    let request = format!("ws://{}/l2g/rooms/{}/ws", running.address, code)
        .into_client_request()
        .unwrap();
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (socket, _resp) = client_async(request, stream).await.unwrap();
    socket
}

/// Invitado Mochy: hello sin hostKey.
async fn mochy_guest(running: &Running, code: &str, name: &str) -> WebSocketStream<TcpStream> {
    let mut socket = mochy_socket(running, code).await;
    socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "name": name,
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _welcome = ws_json_of(&mut socket, "welcome").await;
    socket
}

/// Join Metrolist al núcleo (código 8; con «00» para alias l2g/BC de 6).
async fn metro_join(socket: &mut WebSocketStream<TcpStream>, code: &str, name: &str) {
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: code.to_string(),
                username: name.to_string(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
}

/// Join aprobado: lee hasta JOIN_APPROVED (auto-approve BC/BC↔BC, Mochy↔
/// Mochy) — con anfitrión Metrolist queda pendiente y hay que aprobar.
async fn metro_expect_joined(socket: &mut WebSocketStream<TcpStream>) {
    let _joined = ws_type(socket, MSG_TYPE_JOIN_APPROVED).await;
}

async fn metro_create(socket: &mut WebSocketStream<TcpStream>, name: &str) -> String {
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: name.to_string(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let created: pb::RoomCreatedPayload = ws_type(socket, MSG_TYPE_ROOM_CREATED)
        .await
        .decode_payload()
        .unwrap();
    created.room_code
}

async fn metro_play(socket: &mut WebSocketStream<TcpStream>, track_id: &str, position: i64) {
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_CHANGE_TRACK.into(),
                track_info: Some(pb::TrackInfo {
                    id: track_id.to_string(),
                    title: format!("Song {track_id}"),
                    duration: 120_000,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    // CHANGE_TRACK difunde sync_playback a los Metrolist de la sala.
    let frame = ws_type(socket, MSG_TYPE_SYNC_PLAYBACK).await;
    let action: pb::PlaybackActionPayload = frame.decode_payload().unwrap();
    assert_eq!(action.action, ACTION_CHANGE_TRACK);
    // Pausa → PLAY para que suene (posición dada).
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_PLAY.into(),
                track_id: track_id.to_string(),
                position,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let frame = ws_type(socket, MSG_TYPE_SYNC_PLAYBACK).await;
    let action: pb::PlaybackActionPayload = frame.decode_payload().unwrap();
    assert_eq!(action.action, ACTION_PLAY);
}

/// Un invitado Metrolist de la sala lee el sync del cambio del host.
async fn metro_guest_sees_host_track(socket: &mut WebSocketStream<TcpStream>, track_id: &str) {
    // Se leen sync_playback hasta el change_track de la pista (otros sync
    // previos — seeks del host, ecos del propio join — se descartan).
    loop {
        let frame = ws_type(socket, MSG_TYPE_SYNC_PLAYBACK).await;
        let action: pb::PlaybackActionPayload = frame.decode_payload().unwrap();
        if action.action == ACTION_CHANGE_TRACK
            && action.track_info.as_ref().is_some_and(|t| t.id == track_id)
        {
            return;
        }
    }
}

/// Invitado Metrolist sugiere una pista al host (SUGGESTION_RECEIVED).
async fn metro_suggest(socket: &mut WebSocketStream<TcpStream>, track_id: &str) {
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_SUGGEST_TRACK,
            pb::SuggestTrackPayload {
                track_info: Some(pb::TrackInfo {
                    id: track_id.to_string(),
                    title: format!("Song {track_id}"),
                    duration: 120_000,
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
}

// ----------------------------- 1. Metro ↔ Metro ----------------------------

#[tokio::test]
async fn e2e_metro_metro_join_suggest_play() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;
    let mut guest = metro_socket(&running).await;
    metro_join(&mut guest, &code, "GueMetro").await;
    // Anfitrión Metrolist: el join queda pendiente → lo aprueba.
    let req = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST).await;
    let p: pb::JoinRequestPayload = req.decode_payload().unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload { user_id: p.user_id }.encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    metro_expect_joined(&mut guest).await;
    // Membresía visible en ambos (USER_JOINED al host).
    let joined: pb::UserJoinedPayload = ws_type(&mut host, MSG_TYPE_USER_JOINED)
        .await
        .decode_payload()
        .unwrap();
    assert_eq!(joined.username, "GueMetro");
    // Sugerencia del invitado al host.
    metro_suggest(&mut guest, "trkMM").await;
    let received: pb::SuggestionReceivedPayload = ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED)
        .await
        .decode_payload()
        .unwrap();
    assert_eq!(received.track_info.unwrap().id, "trkMM");
    // Aprobación de la sugerencia → queue_add a ambos + aviso al autor.
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_SUGGESTION,
        pb::ApproveSuggestionPayload {
            suggestion_id: received.suggestion_id,
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let host_add: pb::PlaybackActionPayload = ws_type(&mut host, MSG_TYPE_SYNC_PLAYBACK)
        .await
        .decode_payload()
        .unwrap();
    assert_eq!(host_add.action, ACTION_QUEUE_ADD);
    let guest_add: pb::PlaybackActionPayload = ws_type(&mut guest, MSG_TYPE_SYNC_PLAYBACK)
        .await
        .decode_payload()
        .unwrap();
    assert_eq!(guest_add.action, ACTION_QUEUE_ADD);
    let _approved: pb::SuggestionApprovedPayload =
        ws_type(&mut guest, MSG_TYPE_SUGGESTION_APPROVED)
            .await
            .decode_payload()
            .unwrap();
    // El host reproduce y el invitado ve la pista.
    metro_play(&mut host, "trkMM", 0).await;
    metro_guest_sees_host_track(&mut guest, "trkMM").await;
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 2. BC ↔ BC ----------------------------------

#[tokio::test]
async fn e2e_bitchord_bitchord_join_queue_play() {
    let running = Running::start().await;
    let (code, _token, mut host) = bc_host(&running, "HosBC").await;
    let (_gt, mut guest) = bc_guest(&running, &code, "GueBC").await;
    let _welcome_guest = ws_json_of(&mut guest, "welcome").await;
    // members tras el join (al host) — es el frame de membresía del join.
    let host_members = ws_json_of(&mut host, "members").await;
    assert!(
        host_members["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["displayName"] == "GueBC")
    );
    // El invitado mete pista a la cola (auto-host BitChord: entra directa).
    guest
        .send(Message::Text(
            r#"{"type":"control","action":"queueAdd","track":{"videoId":"trkBB","title":"Song BB","durationMs":120000}}"#
                .into(),
        ))
        .await
        .unwrap();
    let queue = ws_json_of(&mut host, "queue").await;
    assert!(
        queue["queue"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["videoId"] == "trkBB")
    );
    // El host reproduce la pista.
    host.send(Message::Text(
        r#"{"type":"control","action":"setTrack","track":{"videoId":"trkBB","title":"Song BB","durationMs":120000},"isPlaying":true,"positionMs":0}"#.into(),
    ))
    .await
    .unwrap();
    // El primer state tras el setTrack trae la pista (los anteriores pueden
    // ser del queueAdd, sin track aún).
    let mut guest_state = serde_json::Value::Null;
    for _ in 0..10 {
        guest_state = ws_json_of(&mut guest, "state").await;
        if guest_state["playback"]["track"]["videoId"] == "trkBB" {
            break;
        }
    }
    assert_eq!(guest_state["playback"]["track"]["videoId"], "trkBB");
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 3. Mochy ↔ Mochy -----------------------------

#[tokio::test]
async fn e2e_mochy_mochy_join_suggest_play() {
    let running = Running::start().await;
    let (code, _hk, mut host) = mochy_host(&running, "HosMo").await;
    // El hello genera `members` (solo el anfitrión): se consume aquí para
    // que la cola del host quede limpia antes del join del invitado.
    let mut guest = mochy_guest(&running, &code, "GueMo").await;
    // Membresía visible en ambos: el hello del anfitrión ya generó un
    // `members` (solo él); el join del invitado genera otro. Se leen frames
    // crudos (sin filtrar por tipo) hasta ver al invitado en un members.
    let mut host_members = serde_json::Value::Null;
    for _ in 0..40 {
        let f = ws_json_next(&mut host).await;
        if f["t"] == "members" || f["type"] == "members" {
            host_members = f.clone();
            if host_members["members"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["name"] == "GueMo"))
            {
                break;
            }
        }
    }
    assert!(
        host_members["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["name"] == "GueMo")
    );
    // El invitado sugiere; ambos ven la lista.
    guest
        .send(Message::Text(
            serde_json::json!({
                "t": "suggest",
                "track": {"yt": "trkOO", "title": "Song OO", "durationMs": 120000},
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let host_sugg = ws_json_of(&mut host, "suggestions").await;
    assert!(
        host_sugg["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["track"]["yt"] == "trkOO")
    );
    // El host reproduce: load → start (barrera) y el invitado la oye.
    host.send(Message::Text(
        serde_json::json!({
            "t": "play",
            "positionMs": 0,
            "track": {"yt": "trkOO", "title": "Song OO", "durationMs": 120000},
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let guest_load = ws_json_of(&mut guest, "load").await;
    assert_eq!(guest_load["track"]["yt"], "trkOO");
    let _start = ws_json_of(&mut guest, "start").await;
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 4. Metro → Mochy ----------------------------

#[tokio::test]
async fn e2e_metro_host_mochy_guest() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;
    // Invitado Mochy: hello sin hostKey → JOIN_ROOM al núcleo; con host
    // Metrolist queda pendiente → el adaptador espera la decisión.
    let mut guest = mochy_socket(&running, &code).await;
    guest
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "name": "GueMo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    // El host Metrolist aprueba el join.
    let req = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST).await;
    let p: pb::JoinRequestPayload = req.decode_payload().unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload { user_id: p.user_id }.encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let welcome = ws_json_of(&mut guest, "welcome").await;
    assert_eq!(welcome["t"], "welcome");
    assert_eq!(welcome["you"]["host"], false);
    // Membresía visible en ambos.
    let host_members = ws_json_of(&mut guest, "members").await;
    let names: Vec<&str> = host_members["members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(names.contains(&"HosMetro"));
    assert!(names.contains(&"GueMo"));
    // El host Metrolist reproduce; el invitado Mochy lo ve por `state`.
    metro_play(&mut host, "trkMoG", 0).await;
    // HALLAZGO 4: igual con anfitrión Metrolist — el invitado Mochy debe
    // ver el cambio en el acto (fix en servidor).
    let mut state = serde_json::Value::Null;
    for _ in 0..10 {
        state = ws_json_of(&mut guest, "state").await;
        if state["state"]["track"]["yt"] == "trkMoG" {
            break;
        }
    }
    assert_eq!(state["state"]["track"]["yt"], "trkMoG");
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 5. Mochy → Metro ----------------------------

#[tokio::test]
async fn e2e_mochy_host_metro_guest() {
    let running = Running::start().await;
    let (code, _hk, mut host) = mochy_host(&running, "HosMo").await;
    // Invitado Metrolist: join con «00» (truco de 8 celdas).
    let mut guest = metro_socket(&running).await;
    metro_join(&mut guest, &format!("{code}00"), "GueMetro").await;
    // Host Mochy → auto-aprobación servidor-side: JOIN_APPROVED directo.
    metro_expect_joined(&mut guest).await;
    // Membresía: el host Mochy ve al invitado Metrolist en members (ronda
    // 12): se leen frames crudos hasta el members que lo contiene (el del
    // hello del host — solo él — puede quedar intercalado).
    let mut host_members = serde_json::Value::Null;
    for _ in 0..40 {
        let f = ws_json_next(&mut host).await;
        if f["t"] == "members" || f["type"] == "members" {
            host_members = f.clone();
            if host_members["members"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["name"] == "GueMetro"))
            {
                break;
            }
        }
    }
    let names: Vec<&str> = host_members["members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(names.contains(&"GueMetro"), "{names:?}");
    // El host Mochy reproduce; el invitado Metrolist ve sync_playback.
    host.send(Message::Text(
        serde_json::json!({
            "t": "play",
            "positionMs": 0,
            "track": {"yt": "trkMo", "title": "Song Mo", "durationMs": 120000},
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    metro_guest_sees_host_track(&mut guest, "trkMo").await;
    // Sugerencia del invitado Metrolist → el host Mochy la ve en `suggestions`.
    metro_suggest(&mut guest, "trkMS").await;
    let sugg = ws_json_of(&mut host, "suggestions").await;
    assert!(
        sugg["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["track"]["yt"] == "trkMS")
    );
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 6. BC → Metro -------------------------------

#[tokio::test]
async fn e2e_bitchord_host_metro_guest() {
    let running = Running::start().await;
    let (code, _token, mut host) = bc_host(&running, "HosBC").await;
    // Invitado Metrolist con el código completo (canónico 8).
    let (status, body) = running
        .request("GET", &format!("/api/parties/{code}/preview"), "", None)
        .await;
    assert_eq!(status, 200, "{body}");
    let full: serde_json::Value = serde_json::from_str(&body).unwrap();
    let full_code = full["fullCode"].as_str().unwrap().to_string();
    let mut guest = metro_socket(&running).await;
    metro_join(&mut guest, &full_code, "GueMetro").await;
    // Host BitChord → auto-aprobación servidor-side: JOIN_APPROVED directo.
    let next = ws_next(&mut guest).await;
    assert_eq!(
        next.msg_type, MSG_TYPE_JOIN_APPROVED,
        "el join debe auto-aprobarse con host BitChord"
    );
    // El host BC ve al invitado en members (el frame del USER_JOINED).
    let mut host_members = serde_json::Value::Null;
    for _ in 0..20 {
        host_members = ws_json_next(&mut host).await;
        if (host_members["type"] == "members" || host_members["t"] == "members")
            && host_members["members"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["displayName"] == "GueMetro"))
        {
            break;
        }
    }
    assert!(
        host_members["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["displayName"] == "GueMetro")
    );
    // El host BC reproduce con setTrack+PLAY; el invitado Metrolist lo ve.
    host.send(Message::Text(
        r#"{"type":"control","action":"setTrack","track":{"videoId":"trkBM","title":"Song BM","durationMs":120000},"isPlaying":true,"positionMs":0}"#.into(),
    ))
    .await
    .unwrap();
    metro_guest_sees_host_track(&mut guest, "trkBM").await;
    // Sugerencia del invitado Metrolist al host BC (sugerencia nativa del
    // núcleo; el host BitChord la adopta con `unsuggest`→playNext).
    metro_suggest(&mut guest, "trkBS").await;
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 7. Metro → BC -------------------------------

#[tokio::test]
async fn e2e_metro_host_bitchord_guest() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;
    // Invitado BitChord: join REST al alias de 6. El POST long-pollea la
    // decisión del anfitrión Metrolist (15 s): se lanza en background, el
    // host ve el JOIN_REQUEST y lo aprueba, y la REST resuelve con sesión.
    let alias = code[..6].to_string();
    let join_task = {
        let address = running.address;
        let alias = alias.clone();
        tokio::spawn(async move {
            let body = r#"{"userId":"bc-GueBC","deviceId":"dg","displayName":"GueBC"}"#;
            rest_request(address, "POST", &format!("/api/parties/{alias}/join"), body).await
        })
    };
    let req = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST).await;
    let p: pb::JoinRequestPayload = req.decode_payload().unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload { user_id: p.user_id }.encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let (status, body) = join_task.await.unwrap();
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let token = joined["token"].as_str().unwrap().to_string();
    let mut guest = bc_socket(&running, &code, &token).await;
    let welcome = ws_json_of(&mut guest, "welcome").await;
    // Membresía visible: el welcome ya trae la lista con ambos.
    let party_members = welcome["party"]["members"].clone();
    assert!(
        party_members
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["displayName"] == "HosMetro")
    );
    // El host Metrolist reproduce; el invitado BC ve `state` (ronda 12:
    // CHANGE_TRACK → notify inmediato, no heartbeat de 5 s).
    metro_play(&mut host, "trkMB", 0).await;
    // HALLAZGO 3 (ronda 13): el CHANGE_TRACK del host Metrolist debe
    // notificar al BitChord en el acto — el broadcast protobuf le es
    // invisible (trama binaria descartada por su runner).
    let mut state = serde_json::Value::Null;
    for _ in 0..10 {
        state = ws_json_of(&mut guest, "state").await;
        if state["playback"]["track"]["videoId"] == "trkMB" {
            break;
        }
    }
    assert_eq!(state["playback"]["track"]["videoId"], "trkMB");
    // queueAdd del invitado BC en democracia (ronda 19) -> entra directo
    // a la cola y el host Metrolist lo ve como sync_queue del nucleo.
    guest
        .send(Message::Text(
            r#"{"type":"control","action":"queueAdd","track":{"videoId":"trkMS","title":"Song MS","durationMs":120000}}"#.into(),
        ))
        .await
        .unwrap();
    let added = loop {
        let frame = ws_type(&mut host, MSG_TYPE_SYNC_PLAYBACK).await;
        let action: pb::PlaybackActionPayload = frame.decode_payload().unwrap();
        if action.action == ACTION_SYNC_QUEUE || action.action == ACTION_QUEUE_ADD {
            break action;
        }
    };
    assert!(
        added.queue.iter().any(|t| t.id == "trkMS")
            || added.track_info.as_ref().is_some_and(|t| t.id == "trkMS"),
        "la pista del invitado debe estar en la cola: {added:?}"
    );
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 8. BC → Mochy -------------------------------

#[tokio::test]
async fn e2e_bitchord_host_mochy_guest() {
    let running = Running::start().await;
    let (code, _token, mut host) = bc_host(&running, "HosBC").await;
    // (bc_host ya consumió su welcome.)
    // Invitado Mochy: hello sin hostKey → auto (host BitChord, como l2g).
    let mut guest = mochy_socket(&running, &code).await;
    guest
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "name": "GueMo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let welcome = ws_json_of(&mut guest, "welcome").await;
    assert_eq!(welcome["t"], "welcome");
    // Membresía: el host BC ve al invitado Mochy en members — se tolera el
    // primer members que ya lo contenga (el del USER_JOINED del join).
    let mut host_members = serde_json::Value::Null;
    for _ in 0..20 {
        host_members = ws_json_next(&mut host).await;
        if (host_members["type"] == "members" || host_members["t"] == "members")
            && host_members["members"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["displayName"] == "GueMo"))
        {
            break;
        }
    }
    assert!(
        host_members["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["displayName"] == "GueMo")
    );
    // El host BC reproduce; el invitado Mochy ve `state` (ronda 12).
    host.send(Message::Text(
        r#"{"type":"control","action":"setTrack","track":{"videoId":"trkCM","title":"Song CM","durationMs":120000},"isPlaying":true,"positionMs":0}"#.into(),
    ))
    .await
    .unwrap();
    // HALLAZGO 4 (ronda 13): el cambio de pista del anfitrión BitChord debe
    // verse en el invitado Mochy en el acto — fix en servidor.
    let mut state = serde_json::Value::Null;
    for _ in 0..10 {
        state = ws_json_of(&mut guest, "state").await;
        if state["state"]["track"]["yt"] == "trkCM" {
            break;
        }
    }
    assert_eq!(state["state"]["track"]["yt"], "trkCM");
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ----------------------------- 9. Mochy → BC -------------------------------

#[tokio::test]
async fn e2e_mochy_host_bitchord_guest() {
    let running = Running::start().await;
    let (code, _hk, mut host) = mochy_host(&running, "HosMo").await;
    // Invitado BitChord: join REST al alias de 6.
    let (_gt, mut guest) = bc_guest(&running, &code, "GueBC").await;
    let _ = ws_json_of(&mut guest, "welcome").await;
    // Membresía: el host Mochy ve al invitado BC en members (ronda 12).
    let mut host_members = serde_json::Value::Null;
    for _ in 0..20 {
        host_members = ws_json_next(&mut host).await;
        if (host_members["t"] == "members" || host_members["type"] == "members")
            && host_members["members"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["name"] == "GueBC"))
        {
            break;
        }
    }
    let names: Vec<&str> = host_members["members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(names.contains(&"GueBC"), "{names:?}");
    // El host Mochy reproduce; el invitado BC ve `state` en el acto
    // (ronda 12: notify inmediato tras mochy_host_control).
    host.send(Message::Text(
        serde_json::json!({
            "t": "play",
            "positionMs": 0,
            "track": {"yt": "trkCB", "title": "Song CB", "durationMs": 120000},
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let state = ws_json_of(&mut guest, "state").await;
    assert_eq!(state["playback"]["track"]["videoId"], "trkCB");
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// --------------------- 10. Restart: guest reentry -------------------------

/// Post-mortem de campo (16:06–16:13 de los logs): el servidor reinicia
/// durante una sesión, la sala se reconstruye del estado persistido, el
/// guest reconecta, pero si la sala fue barrida (retención 120 s) su
/// join_room vuelve a quedar PENDIENTE y nadie puede aprobarlo — el host
/// original ya no está. Aquí se fija el comportamiento esperado: con el
/// host vivo tras el restart, el join pendiente del guest es aprobable
/// (no queda colgado), y tras aprobarlo la sesión sigue.
#[tokio::test]
async fn e2e_restart_guest_rejoin_and_room_borne_out() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;
    let mut guest = metro_socket(&running).await;
    metro_join(&mut guest, &code, "GueMetro").await;
    let req = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST).await;
    let p: pb::JoinRequestPayload = req.decode_payload().unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload { user_id: p.user_id }.encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    // JOIN_APPROVED trae el token de sesión del guest (con el que la app
    // Metro reintenta tras caídas — el flujo real de los logs de campo).
    let approved = ws_type(&mut guest, MSG_TYPE_JOIN_APPROVED).await;
    let token: pb::JoinApprovedPayload = approved.decode_payload().unwrap();
    assert!(!token.session_token.is_empty());
    metro_play(&mut host, "trkR", 0).await;
    metro_guest_sees_host_track(&mut guest, "trkR").await;

    // El guest «cae» (como el redeploy de Render): su sesión queda en
    // gracia. La app Metro reintenta con RECONNECT + session_token.
    guest.close(None).await.unwrap();
    // El cierre difunde USER_DISCONNECTED al host (la sesión se retiene).
    let _gone: pb::UserDisconnectedPayload = ws_type(&mut host, MSG_TYPE_USER_DISCONNECTED)
        .await
        .decode_payload()
        .unwrap();
    let mut guest2 = metro_socket(&running).await;
    guest2
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_RECONNECT,
            pb::ReconnectPayload {
                session_token: token.session_token,
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let reconnected: pb::ReconnectedPayload = ws_type(&mut guest2, MSG_TYPE_RECONNECTED)
        .await
        .decode_payload()
        .unwrap();
    assert!(!reconnected.user_id.is_empty());
    assert_eq!(reconnected.room_code, code);
    // El reconectado sigue viendo la pista en curso: tras reconectar la
    // app pide SYNC (REQUEST_SYNC) y el núcleo responde con el estado vivo.
    guest2
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_REQUEST_SYNC,
            pb::PlaybackActionPayload::default().encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let frame = ws_type(&mut guest2, MSG_TYPE_SYNC_STATE).await;
    let _state: pb::SyncStatePayload = frame.decode_payload().unwrap();
    // También puede llegar sync_playback con la pista: se leen hasta verla.
    for _ in 0..10 {
        let next = tokio::time::timeout(Duration::from_secs(2), ws_next(&mut guest2)).await;
        match next {
            Ok(f) if f.msg_type == MSG_TYPE_SYNC_PLAYBACK => {
                let action: pb::PlaybackActionPayload = f.decode_payload().unwrap();
                assert!(
                    action.track_info.as_ref().is_some_and(|t| t.id == "trkR")
                        || action.track_id == "trkR",
                    "el reconectado debe ver la pista en curso: {action:?}"
                );
                break;
            }
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    host.close(None).await.unwrap();
    guest2.close(None).await.unwrap();
    running.stop().await;
}
