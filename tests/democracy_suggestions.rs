//! Ronda 19 — democracia híbrida + sugerencias cross-protocolo.
//!
//! Matriz: por defecto (`hostOnlyControl=false`) cualquier invitado
//! controla directo; con host-only, la pista pedida se sugiere según la
//! cara del anfitrión (banner Metrolist, lista Mochy, rechazo visible
//! BitChord) y el resto rebota. Sugerencia a anfitrión BitChord en
//! democracia se auto-aprueba a la cola con aviso al autor. Joins y
//! sugerencias pendientes se resuelven al pasar el anfitrión a
//! BitChord/Mochy por failover/transferencia.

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
    client::Client,
    config::*,
    model::GoTime,
    policy::UaPolicy,
    server::Server,
    store::Store,
    wire::{self, pb},
};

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
    async fn request(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        rest_request(self.address, method, path, body.unwrap_or("")).await
    }
    fn room(&self, code: &str) -> Arc<zynchro::server::Room> {
        let registry = self.server.registry.read();
        registry
            .rooms
            .values()
            .find(|r| r.code == code || r.code.starts_with(code))
            .unwrap()
            .clone()
    }
}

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

type Socket = WebSocketStream<TcpStream>;

async fn metro_socket(running: &Running) -> Socket {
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

async fn ws_next(socket: &mut Socket) -> wire::DecodedRequest {
    loop {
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

async fn ws_type(socket: &mut Socket, kind: &str) -> wire::DecodedRequest {
    loop {
        let frame = ws_next(socket).await;
        if frame.msg_type == kind {
            return frame;
        }
    }
}

async fn ws_json_next(socket: &mut Socket) -> serde_json::Value {
    loop {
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

async fn ws_json_of(socket: &mut Socket, kind: &str) -> serde_json::Value {
    loop {
        let frame = ws_json_next(socket).await;
        if frame["type"] == kind || frame["t"] == kind {
            return frame;
        }
    }
}

async fn metro_create(socket: &mut Socket, name: &str) -> String {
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

async fn metro_join(socket: &mut Socket, code: &str, name: &str) {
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

/// Aprueba el próximo join pendiente desde el banner del anfitrión.
async fn metro_approve_next_join(host: &mut Socket) -> String {
    let req: pb::JoinRequestPayload = ws_type(host, MSG_TYPE_JOIN_REQUEST)
        .await
        .decode_payload()
        .unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload {
            user_id: req.user_id.clone(),
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    req.user_id
}

fn track(id: &str) -> pb::TrackInfo {
    pb::TrackInfo {
        id: id.to_string(),
        title: format!("Song {id}"),
        duration: 120_000,
        ..Default::default()
    }
}

async fn metro_suggest(socket: &mut Socket, track_id: &str) {
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_SUGGEST_TRACK,
            pb::SuggestTrackPayload {
                track_info: Some(track(track_id)),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
}

async fn bc_socket(running: &Running, code: &str, token: &str) -> Socket {
    let mut request = format!("ws://{}/ws/parties/{code}", running.address)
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

async fn bc_host(running: &Running, name: &str) -> (String, Socket) {
    let body = serde_json::json!({"userId":"bcHost","deviceId":"d1","displayName":name});
    let (status, resp) = running
        .request("POST", "/api/parties", Some(&body.to_string()))
        .await;
    assert_eq!(status, 201, "{resp}");
    let created: serde_json::Value = serde_json::from_str(&resp).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();
    let mut socket = bc_socket(running, &code, &token).await;
    let _ = ws_json_of(&mut socket, "welcome").await;
    (code, socket)
}

/// Invitado BitChord con anfitrión Metrolist: el POST long-pollea y el
/// anfitrión aprueba desde su banner.
async fn bc_guest_metro_host(
    running: &Running,
    host: &mut Socket,
    code: &str,
    name: &str,
) -> Socket {
    let address = running.address;
    let path = format!("/api/parties/{code}/join");
    let body =
        serde_json::json!({"userId":format!("bc-{name}"),"deviceId":"dg","displayName":name})
            .to_string();
    let join = tokio::spawn(async move { rest_request(address, "POST", &path, &body).await });
    metro_approve_next_join(host).await;
    let (status, resp) = join.await.unwrap();
    assert_eq!(status, 200, "{resp}");
    let joined: serde_json::Value = serde_json::from_str(&resp).unwrap();
    let token = joined["token"].as_str().unwrap().to_string();
    let mut socket = bc_socket(running, code, &token).await;
    let _ = ws_json_of(&mut socket, "welcome").await;
    socket
}

async fn mochy_socket(running: &Running, code: &str) -> Socket {
    let request = format!("ws://{}/l2g/rooms/{code}/ws", running.address)
        .into_client_request()
        .unwrap();
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (socket, _resp) = client_async(request, stream).await.unwrap();
    socket
}

/// Invitado Mochy con anfitrión Metrolist: el hello espera el banner.
async fn mochy_guest_metro_host(
    running: &Running,
    host: &mut Socket,
    code: &str,
    name: &str,
) -> Socket {
    let mut socket = mochy_socket(running, code).await;
    socket
        .send(Message::Text(
            serde_json::json!({"t":"hello","v":1,"name":name})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    metro_approve_next_join(host).await;
    let _ = ws_json_of(&mut socket, "welcome").await;
    socket
}

// ------------------- Invitado Metrolist: democracia/host-only --------------

fn local_client(server: &Server) -> Arc<Client> {
    let client = server.new_client(String::new(), "Metrolist/test");
    server
        .registry
        .write()
        .clients
        .insert(client.connection_id, client.clone());
    client
}

async fn dispatch<M: prost::Message>(
    server: &Server,
    client: &Arc<Client>,
    kind: &str,
    payload: M,
) {
    server
        .handle_message(
            client,
            wire::encode_envelope(kind, payload.encode_to_vec(), 0, false),
            server.now_ms(),
        )
        .await;
}

fn drain(client: &Client) -> Vec<wire::DecodedRequest> {
    let mut out = Vec::new();
    while let Some(msg) = client.take_message() {
        out.push(wire::decode_request(msg).unwrap());
    }
    out
}

#[tokio::test]
async fn metro_guest_controls_in_democracy_and_suggests_in_host_only() {
    let s = server();
    let host = local_client(&s);
    let guest = local_client(&s);
    dispatch(
        &s,
        &host,
        MSG_TYPE_CREATE_ROOM,
        pb::CreateRoomPayload {
            username: "Host".into(),
        },
    )
    .await;
    let created: pb::RoomCreatedPayload = drain(&host)[0].decode_payload().unwrap();
    dispatch(
        &s,
        &guest,
        MSG_TYPE_JOIN_ROOM,
        pb::JoinRoomPayload {
            room_code: created.room_code.clone(),
            username: "Guest".into(),
        },
    )
    .await;
    let join_req: pb::JoinRequestPayload = drain(&host)
        .into_iter()
        .find(|m| m.msg_type == MSG_TYPE_JOIN_REQUEST)
        .unwrap()
        .decode_payload()
        .unwrap();
    dispatch(
        &s,
        &host,
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload {
            user_id: join_req.user_id,
        },
    )
    .await;
    drain(&host);
    drain(&guest);
    let room = host.room().unwrap();
    assert!(
        !room.inner.read().bc.host_only_control,
        "default democrático"
    );

    // Democracia: el invitado cambia la pista directo.
    dispatch(
        &s,
        &guest,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_CHANGE_TRACK.into(),
            track_info: Some(track("guestPick")),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        room.inner
            .read()
            .state
            .current_track()
            .map(|t| t.id().to_owned()),
        Some("guestPick".to_string())
    );
    drain(&host);
    drain(&guest);

    // Host-only: change_track se sugiere al banner, la pista no cambia;
    // pause rebota not_host.
    room.inner.write().bc.host_only_control = true;
    dispatch(
        &s,
        &guest,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_CHANGE_TRACK.into(),
            track_info: Some(track("wanted")),
            ..Default::default()
        },
    )
    .await;
    let host_msgs = drain(&host);
    let suggestion: pb::SuggestionReceivedPayload = host_msgs
        .iter()
        .find(|m| m.msg_type == MSG_TYPE_SUGGESTION_RECEIVED)
        .expect("banner de sugerencia al anfitrión")
        .decode_payload()
        .unwrap();
    assert_eq!(suggestion.track_info.unwrap().id, "wanted");
    assert_eq!(
        room.inner
            .read()
            .state
            .current_track()
            .map(|t| t.id().to_owned()),
        Some("guestPick".to_string()),
        "en host-only la pista no cambia sin aprobación"
    );
    dispatch(
        &s,
        &guest,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_PAUSE.into(),
            position: 0,
            ..Default::default()
        },
    )
    .await;
    let guest_msgs = drain(&guest);
    let err: pb::ErrorPayload = guest_msgs
        .iter()
        .find(|m| m.msg_type == MSG_TYPE_ERROR)
        .expect("pause en host-only rebota")
        .decode_payload()
        .unwrap();
    assert_eq!(err.code, "not_host");
}

#[tokio::test]
async fn guest_host_sequence_does_not_poison_host() {
    let s = server();
    let host = local_client(&s);
    let guest = local_client(&s);
    dispatch(
        &s,
        &host,
        MSG_TYPE_CREATE_ROOM,
        pb::CreateRoomPayload {
            username: "Host".into(),
        },
    )
    .await;
    let created: pb::RoomCreatedPayload = drain(&host)[0].decode_payload().unwrap();
    dispatch(
        &s,
        &guest,
        MSG_TYPE_JOIN_ROOM,
        pb::JoinRoomPayload {
            room_code: created.room_code,
            username: "Guest".into(),
        },
    )
    .await;
    let join_req: pb::JoinRequestPayload = drain(&host)
        .into_iter()
        .find(|m| m.msg_type == MSG_TYPE_JOIN_REQUEST)
        .unwrap()
        .decode_payload()
        .unwrap();
    dispatch(
        &s,
        &host,
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload {
            user_id: join_req.user_id,
        },
    )
    .await;
    let room = host.room().unwrap();
    // El invitado en democracia encola y salta con host_sequence envenenada.
    dispatch(
        &s,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_CHANGE_TRACK.into(),
            track_info: Some(track("first")),
            host_sequence: 1,
            ..Default::default()
        },
    )
    .await;
    dispatch(
        &s,
        &guest,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_QUEUE_ADD.into(),
            track_info: Some(track("second")),
            host_sequence: u64::MAX,
            ..Default::default()
        },
    )
    .await;
    dispatch(
        &s,
        &guest,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_SKIP_NEXT.into(),
            host_sequence: u64::MAX,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        room.inner.read().last_host_sequence,
        1,
        "la secuencia del invitado se ignora"
    );
    assert_eq!(
        room.inner
            .read()
            .state
            .current_track()
            .map(|t| t.id().to_owned()),
        Some("second".to_string()),
        "skip_next del invitado en democracia aplica"
    );
    // track_revision coherente tras el skip cross-protocolo: buffer_ready
    // con la revisión del salto no rebota stale_track.
    let revision = room.inner.read().track_revision;
    assert!(revision > 0);
    drain(&guest);
    dispatch(
        &s,
        &guest,
        MSG_TYPE_BUFFER_READY,
        pb::BufferReadyPayload {
            track_id: "second".into(),
            track_revision: revision,
        },
    )
    .await;
    assert!(
        drain(&guest)
            .iter()
            .any(|m| m.msg_type == MSG_TYPE_BUFFER_COMPLETE),
        "buffer_ready tras skip del invitado completa"
    );
    // El anfitrión sigue controlando con su secuencia normal.
    drain(&host);
    dispatch(
        &s,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_PLAY.into(),
            track_id: "second".into(),
            position: 0,
            host_sequence: 2,
            ..Default::default()
        },
    )
    .await;
    assert!(
        drain(&host).iter().all(|m| m.msg_type != MSG_TYPE_ERROR),
        "el anfitrión no queda en stale_action"
    );
    assert_eq!(room.inner.read().last_host_sequence, 2);
}

// ---------------- Sugerencia Metrolist -> anfitrión BitChord ---------------

#[tokio::test]
async fn metro_suggestion_to_bc_host_auto_approves_or_rejects_by_flag() {
    let running = Running::start().await;
    let (code, mut host) = bc_host(&running, "HosBC").await;
    // Invitado Metrolist: join auto-aprobado con anfitrión BitChord.
    let (status, body) = running
        .request("GET", &format!("/api/parties/{code}/preview"), None)
        .await;
    assert_eq!(status, 200, "{body}");
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    let full = preview["fullCode"].as_str().unwrap().to_string();
    let mut guest = metro_socket(&running).await;
    metro_join(&mut guest, &full, "GueMetro").await;
    let _ = ws_type(&mut guest, MSG_TYPE_JOIN_APPROVED).await;

    // Democracia: la sugerencia se auto-aprueba a la cola y el autor
    // recibe suggestion_approved (antes: agujero negro).
    metro_suggest(&mut guest, "autoPick").await;
    let approved: pb::SuggestionApprovedPayload = ws_type(&mut guest, MSG_TYPE_SUGGESTION_APPROVED)
        .await
        .decode_payload()
        .unwrap();
    assert_eq!(approved.track_info.unwrap().id, "autoPick");
    let queue = loop {
        let frame = ws_json_of(&mut host, "queue").await;
        if frame["queue"]["items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|t| t["videoId"] == "autoPick"))
        {
            break frame;
        }
    };
    assert!(queue["queue"]["items"].is_array());
    assert!(running.room(&code).inner.read().suggestions.is_empty());

    // Host-only vía toggle nativo BitChord: la siguiente sugerencia se
    // rechaza con aviso visible al autor y no entra en cola.
    host.send(Message::Text(
        r#"{"type":"control","action":"setHostOnlyControl","enabled":true}"#.into(),
    ))
    .await
    .unwrap();
    let members = loop {
        let frame = ws_json_of(&mut host, "members").await;
        if frame["hostOnlyControl"] == true {
            break frame;
        }
    };
    assert_eq!(members["hostOnlyControl"], true);
    metro_suggest(&mut guest, "blockedPick").await;
    let rejected: pb::SuggestionRejectedPayload = ws_type(&mut guest, MSG_TYPE_SUGGESTION_REJECTED)
        .await
        .decode_payload()
        .unwrap();
    assert!(!rejected.reason.is_empty());
    let room = running.room(&code);
    assert!(room.inner.read().suggestions.is_empty());
    assert!(
        room.inner
            .read()
            .state
            .queue()
            .iter()
            .all(|t| t.id() != "blockedPick"),
        "la rechazada no entra en cola"
    );
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ------------------- Avisos a autores BitChord y Mochy ---------------------

#[tokio::test]
async fn bc_author_gets_translated_approved_and_rejected_notices() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;
    let mut guest = bc_guest_metro_host(&running, &mut host, &code, "Bob").await;
    // Host-only: queueAdd del invitado BC se sugiere al banner.
    running.room(&code).inner.write().bc.host_only_control = true;
    guest
        .send(Message::Text(
            r#"{"type":"control","action":"queueAdd","track":{"videoId":"bcPick","title":"BC Pick","durationMs":120000}}"#.into(),
        ))
        .await
        .unwrap();
    let suggestion: pb::SuggestionReceivedPayload =
        ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED)
            .await
            .decode_payload()
            .unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_SUGGESTION,
        pb::ApproveSuggestionPayload {
            suggestion_id: suggestion.suggestion_id,
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    // El autor BC recibe activity suggestionApproved traducido.
    let activity = loop {
        let frame = ws_json_of(&mut guest, "activity").await;
        if frame["action"] == "suggestionApproved" {
            break frame;
        }
    };
    assert!(
        activity["detail"].as_str().unwrap().contains("BC Pick"),
        "{activity}"
    );

    // Segunda sugerencia rechazada: error suggestion_rejected visible.
    guest
        .send(Message::Text(
            r#"{"type":"control","action":"queueAdd","track":{"videoId":"bcNope","title":"BC Nope","durationMs":120000}}"#.into(),
        ))
        .await
        .unwrap();
    let suggestion2: pb::SuggestionReceivedPayload =
        ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED)
            .await
            .decode_payload()
            .unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_REJECT_SUGGESTION,
        pb::RejectSuggestionPayload {
            suggestion_id: suggestion2.suggestion_id,
            reason: "Ahora no".into(),
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let error = loop {
        let frame = ws_json_of(&mut guest, "error").await;
        if frame["error"] == "suggestion_rejected" {
            break frame;
        }
    };
    assert_eq!(error["message"], "Ahora no");
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn mochy_author_gets_translated_notices_and_suggests_in_host_only() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;
    let mut guest = mochy_guest_metro_host(&running, &mut host, &code, "Miko").await;

    // Democracia: el invitado Mochy reproduce directo con anfitrión
    // Metrolist (sin barrera: la barrera es solo con anfitrión Mochy).
    guest
        .send(Message::Text(
            serde_json::json!({
                "t":"play","positionMs":0,
                "track":{"yt":"moPick","title":"Mo Pick","durationMs":120000}
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let state = loop {
        let frame = ws_json_of(&mut guest, "state").await;
        if frame["state"]["track"]["yt"] == "moPick" {
            break frame;
        }
    };
    assert_eq!(state["state"]["track"]["title"], "Mo Pick");

    // Host-only: el play del invitado se sugiere al banner; al aprobar,
    // el autor Mochy recibe el aviso traducido y la lista queda vacía.
    running.room(&code).inner.write().bc.host_only_control = true;
    guest
        .send(Message::Text(
            serde_json::json!({
                "t":"play","positionMs":0,
                "track":{"yt":"moWant","title":"Mo Want","durationMs":120000}
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let suggestion: pb::SuggestionReceivedPayload =
        ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED)
            .await
            .decode_payload()
            .unwrap();
    assert_eq!(suggestion.track_info.as_ref().unwrap().id, "moWant");
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_SUGGESTION,
        pb::ApproveSuggestionPayload {
            suggestion_id: suggestion.suggestion_id,
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    // Aviso traducido + lista refrescada vacía (orden entre frames libre).
    let (mut notice, mut list_empty) = (None, false);
    while notice.is_none() || !list_empty {
        let frame = ws_json_next(&mut guest).await;
        if frame["t"] == "suggestion" {
            notice = Some(frame);
        } else if frame["t"] == "suggestions"
            && frame["items"].as_array().is_some_and(|i| i.is_empty())
        {
            list_empty = true;
        }
    }
    assert_eq!(notice.unwrap()["status"], "approved");
    // Rechazo: error nativo suggestion_rejected al autor Mochy.
    guest
        .send(Message::Text(
            serde_json::json!({
                "t":"suggest",
                "track":{"yt":"moNope","title":"Mo Nope","durationMs":120000}
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let suggestion2: pb::SuggestionReceivedPayload =
        ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED)
            .await
            .decode_payload()
            .unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_REJECT_SUGGESTION,
        pb::RejectSuggestionPayload {
            suggestion_id: suggestion2.suggestion_id,
            reason: String::new(),
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let error = loop {
        let frame = ws_json_of(&mut guest, "error").await;
        if frame["code"] == "suggestion_rejected" {
            break frame;
        }
    };
    assert_eq!(error["about"], "suggest");
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

// ---------------- Failover con join y sugerencia pendientes ----------------

#[tokio::test]
async fn failover_to_bc_host_resolves_pending_join_and_suggestion() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    let code = metro_create(&mut host, "HosMetro").await;

    // Invitado Metrolist que sugerirá y luego se desconectará.
    let mut suggester = metro_socket(&running).await;
    metro_join(&mut suggester, &code, "Sug").await;
    metro_approve_next_join(&mut host).await;
    let _ = ws_type(&mut suggester, MSG_TYPE_JOIN_APPROVED).await;

    // Invitado BitChord aprobado: será el deputy del failover.
    let mut bc_guest = bc_guest_metro_host(&running, &mut host, &code, "Deputy").await;

    // Sugerencia pendiente (banner sin responder) y join pendiente.
    metro_suggest(&mut suggester, "pendingPick").await;
    let _banner: pb::SuggestionReceivedPayload = ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED)
        .await
        .decode_payload()
        .unwrap();
    let mut pending = metro_socket(&running).await;
    metro_join(&mut pending, &code, "Pending").await;
    let _join_req: pb::JoinRequestPayload = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST)
        .await
        .decode_payload()
        .unwrap();

    // El autor se va (el deputy queda único conectado) y el anfitrión
    // se desconecta: failover a BitChord resuelve ambos pendientes.
    suggester.close(None).await.unwrap();
    host.close(None).await.unwrap();
    let room = running.room(&code);
    for _ in 0..50 {
        if room.inner.read().host_disconnected_at.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(room.inner.read().host_disconnected_at.is_some());
    assert_eq!(room.inner.read().pending_joins.len(), 1);
    assert_eq!(room.inner.read().suggestions.len(), 1);
    let at = room.inner.read().host_disconnected_at.unwrap();
    running
        .server
        .failover_hosts_once(GoTime(at.0 + time::Duration::seconds(31)))
        .await;

    // Join auto-aprobado (sin banner BitChord) y sugerencia auto-aprobada
    // a la cola en democracia; nada queda atascado.
    let _ = ws_type(&mut pending, MSG_TYPE_JOIN_APPROVED).await;
    {
        let inner = room.inner.read();
        assert!(inner.pending_joins.is_empty());
        assert!(inner.suggestions.is_empty());
        assert!(
            inner.state.queue().iter().any(|t| t.id() == "pendingPick"),
            "la sugerencia pendiente entra en cola tras el failover"
        );
        assert!(
            inner.host.as_ref().is_some_and(|h| h.is_bitchord()),
            "el nuevo anfitrión es el invitado BitChord"
        );
    }
    // El nuevo anfitrión BC ve la cola comunicada con la pista.
    let queue = loop {
        let frame = ws_json_of(&mut bc_guest, "queue").await;
        if frame["queue"]["items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|t| t["videoId"] == "pendingPick"))
        {
            break frame;
        }
    };
    assert!(queue["queue"]["items"].is_array());
    pending.close(None).await.unwrap();
    bc_guest.close(None).await.unwrap();
    running.stop().await;
}
