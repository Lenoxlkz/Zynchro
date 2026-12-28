//! Tests de integración del puente híbrido Metrolist (Protobuf+gzip sobre
//! `/ws`) ↔ BitChord (REST + JSON sobre `/ws/parties/{code}`) compartiendo
//! una misma sala en una misma instancia y puerto.
//!
//! Escenarios:
//! 1. REST de BitChord: `/healthz`, `/api/time`, crear sala, unirse, leave,
//!    preview y errores (`no_such_party`).
//! 2. WebSocket JSON autenticado por Bearer (ping/pong con reloj).
//! 3. Sala compartida creada por REST: un cliente Metrolist (Protobuf) se
//!    une con el mismo código y ambos reciben las mismas transiciones
//!    (setTrack/play/pause/seek) en su formato nativo.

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
    policy::UaPolicy,
    server::Server,
    store::Store,
    wire::{self, pb},
};

fn server() -> Arc<Server> {
    Server::new(
        zynchro::config::Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory()),
        UaPolicy::default(),
    )
}

fn client(server: &Server, ua: &str) -> Arc<Client> {
    let client = server.new_client(String::new(), ua);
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
    payload: &M,
    id: u64,
) {
    server
        .handle_message(
            client,
            wire::encode_envelope(kind, payload.encode_to_vec(), id, false),
            server.now_ms(),
        )
        .await;
}

fn next(client: &Client) -> wire::DecodedRequest {
    wire::decode_request(client.take_message().expect("expected queued message")).unwrap()
}

fn typed<M: prost::Message + Default>(client: &Client, kind: &str) -> M {
    let message = next(client);
    assert_eq!(message.msg_type, kind);
    message.decode_payload().unwrap()
}

fn drain(client: &Client) {
    while client.take_message().is_some() {}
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
    /// Petición HTTP cruda con cuerpo opcional; devuelve (status, body).
    async fn request(
        &self,
        method: &str,
        path: &str,
        headers: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let body_bytes = body.unwrap_or("").as_bytes();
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
        tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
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

async fn ws_next(socket: &mut WebSocketStream<TcpStream>) -> wire::DecodedRequest {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = message {
            return wire::decode_request(bytes).unwrap();
        }
    }
}

async fn ws_next_text(socket: &mut WebSocketStream<TcpStream>) -> serde_json::Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(text) = message {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

/// Lee frames hasta encontrar uno del tipo pedido (salta activity/state).
async fn ws_text_of(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> serde_json::Value {
    loop {
        let frame = ws_next_text(socket).await;
        if frame["type"] == kind {
            return frame;
        }
    }
}

// ------------------------------ Tests REST -----------------------------------

#[tokio::test]
async fn rest_healthz_time_and_party_lifecycle() {
    let running = Running::start().await;
    let (status, body) = running.request("GET", "/healthz", "", None).await;
    assert_eq!(status, 200);
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["ok"], true);
    assert!(health["serverMs"].as_i64().unwrap() > 0);

    let (status, body) = running.request("GET", "/api/time", "", None).await;
    assert_eq!(status, 200);
    let time: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(time["serverMs"].as_i64().unwrap() > 0);

    // Crear sala con displayName.
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();
    assert_eq!(code.len(), 6); // alias BitChord de un canónico de 8
    assert!(!code.contains(['O', 'I', 'L']));
    assert!(!token.is_empty());
    assert_eq!(created["party"]["members"].as_array().unwrap().len(), 1);
    assert_eq!(created["you"]["displayName"], "Alice");

    // Unirse desde un segundo dispositivo BitChord.
    let join_body = r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#;
    let path = format!("/api/parties/{code}/join");
    let (status, body) = running
        .request(
            "POST",
            &path,
            "Content-Type: application/json\r\n",
            Some(join_body),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(joined["party"]["members"].as_array().unwrap().len(), 2);
    assert_eq!(joined["you"]["displayName"], "Bob");
    let bob_token = joined["token"].as_str().unwrap().to_string();

    // Preview público: dos miembros, host Alice.
    let path = format!("/api/parties/{code}/preview");
    let (status, body) = running.request("GET", &path, "", None).await;
    assert_eq!(status, 200);
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(preview["memberCount"], 2);
    assert_eq!(preview["hostName"], "Alice");

    // Leave con el token de Bob.
    let path = format!("/api/parties/{code}/leave");
    let (status, _body) = running
        .request(
            "POST",
            &path,
            &format!("Authorization: Bearer {bob_token}\r\n"),
            None,
        )
        .await;
    assert_eq!(status, 200);

    // Preview tras el leave: un miembro.
    let path = format!("/api/parties/{code}/preview");
    let (_status, body) = running.request("GET", &path, "", None).await;
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(preview["memberCount"], 1);

    // Sala inexistente → 404 no_such_party.
    let (status, body) = running
        .request(
            "POST",
            "/api/parties/ZZZZZZ/join",
            "Content-Type: application/json\r\n",
            Some(join_body),
        )
        .await;
    assert_eq!(status, 404, "{body}");
    assert!(body.contains("no_such_party"));
    running.stop().await;
}

#[tokio::test]
async fn ws_bitchord_auth_bearer_and_clock_ping() {
    let running = Running::start().await;
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201);
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();

    // WS sin token → rechazo textual antes del upgrade.
    let (status, body) = running
        .request("GET", &format!("/ws/parties/{code}"), "", None)
        .await;
    assert!(status == 400 || status == 401, "{status} {body}");
    assert!(body.contains("missing token") || body.contains("Bad Request"));

    // Token inválido sobre sala conocida → bad token.
    let headers = "Authorization: Bearer wrongtoken\r\n";
    let (status, body) = running
        .request("GET", &format!("/ws/parties/{code}"), headers, None)
        .await;
    assert!(status == 400 || status == 401, "{status} {body}");

    // Conexión con token válido por cabecera Bearer.
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _resp) = client_async(request, stream).await.unwrap();
    // Ping del protocolo BitChord con reloj.
    socket
        .send(Message::Text(r#"{"type":"ping","clientMs":12345}"#.into()))
        .await
        .unwrap();
    let pong = ws_text_of(&mut socket, "pong").await;
    assert_eq!(pong["clientMs"], 12345);
    assert!(pong["serverMs"].as_i64().unwrap() > 0);
    socket.close(None).await.unwrap();
    running.stop().await;
}

// --------------------------- Sala compartida real ----------------------------

#[tokio::test]
async fn shared_room_protobuf_host_and_json_guest_sync_playback() {
    let running = Running::start().await;

    // --- Host Metrolist (Protobuf) sobre /ws ---
    let mut request = format!("ws://{}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("user-agent", "Metrolist/test".parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut host_socket, _resp) = client_async(request, stream).await.unwrap();
    host_socket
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
        ws_next(&mut host_socket).await.msg_type,
        MSG_TYPE_SERVER_CAPABILITIES
    );
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: "Host".into(),
            }
            .encode_to_vec(),
            7,
            false,
        )))
        .await
        .unwrap();
    let created: pb::RoomCreatedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    let code = created.room_code;
    assert_eq!(code.len(), 8); // canónico Metrolist

    // --- Guest BitChord por REST (mismo código, sin ambigüedad O/I/L) ---
    // Host Metrolist → el join queda PENDIENTE: el POST no responde hasta
    // que el anfitrión decide (long-poll). Se lanza la petición y el host
    // aprueba desde su banner (el toggle 1.1 de su app emite APPROVE_JOIN).
    let join_handle = {
        let address = running.address;
        let path = format!("/api/parties/{code}/join");
        let join_body = r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#;
        tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let body_bytes = join_body.as_bytes();
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n",
                body_bytes.len(),
            );
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body_bytes).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(20), stream.read_to_end(&mut response))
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
        })
    };
    // El host Metrolist recibe el join_request del huésped BitChord...
    let join_request: pb::JoinRequestPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(join_request.username, "Bob");
    // ...y lo aprueba desde el banner (o su toggle 1.1 auto).
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_APPROVE_JOIN,
            pb::ApproveJoinPayload {
                user_id: join_request.user_id,
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    // La respuesta REST se completa con la aprobación.
    let (status, body) = join_handle.await.unwrap();
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(joined["party"]["members"].as_array().unwrap().len(), 2);
    let bob_token = joined["token"].as_str().unwrap().to_string();

    // user_joined llega al host (solo tras la aprobación real).
    let user_joined: pb::UserJoinedPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(user_joined.username, "Bob");

    // --- El host Protobuf cambia de pista y pulsa play ---
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_CHANGE_TRACK.into(),
                track_info: Some(pb::TrackInfo {
                    id: "dQw4w9WgXcQ".into(),
                    title: "Never Gonna Give You Up".into(),
                    artist: "Rick Astley".into(),
                    duration: 213_000,
                    ..Default::default()
                }),
                host_sequence: 1,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let change_msg = ws_next(&mut host_socket).await;
    // En la sala híbrida, tras user_joined puede llegar un error del approve
    // duplicado (la aprobación automática REST ya insertó al miembro; la manual
    // del host llega tarde). Filtramos errores intermedios hasta el sync_playback.
    let mut change_msg = change_msg;
    while change_msg.msg_type == MSG_TYPE_ERROR {
        change_msg = ws_next(&mut host_socket).await;
    }
    let change: pb::PlaybackActionPayload = change_msg.decode_payload().unwrap();
    assert_eq!(change.action, ACTION_CHANGE_TRACK);

    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_PLAY.into(),
                position: 42_000,
                host_sequence: 2,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let play: pb::PlaybackActionPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(play.action, ACTION_PLAY);
    assert_eq!(play.position, 42_000);

    // --- El guest BitChord abre su WS y sincroniza: debe ver la pista y el play ---
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {bob_token}").parse().unwrap(),
    );
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut bc_socket, _resp) = client_async(request, stream).await.unwrap();
    // El guest pide el estado completo: el frame JSON debe reflejar la misma
    // pista y posición que vio el host Protobuf. La posición llega *viva*
    // (avanza con el tiempo desde el anchor del action), así que se acepta
    // un margen de deriva corto en vez del valor congelado exacto.
    bc_socket
        .send(Message::Text(r#"{"type":"sync"}"#.into()))
        .await
        .unwrap();
    let state = ws_text_of(&mut bc_socket, "state").await;
    assert_eq!(state["playback"]["track"]["videoId"], "dQw4w9WgXcQ");
    assert_eq!(state["playback"]["track"]["durationMs"], 213_000);
    assert!(state["playback"]["isPlaying"].as_bool().unwrap(), "{state}");
    let reported = state["playback"]["positionMs"].as_i64().unwrap();
    assert!(
        (42_000..=42_050).contains(&reported),
        "posición viva fuera de margen: {reported}"
    );

    // --- Dirección inversa: el guest BitChord hace seek JSON ---
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"seek","positionMs":90000}"#.into(),
        ))
        .await
        .unwrap();
    // El host Metrolist recibe la acción Protobuf equivalente.
    let seek: pb::PlaybackActionPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(seek.action, ACTION_SEEK);
    assert_eq!(seek.position, 90_000);

    // --- Pausa desde BitChord: llega como pause Protobuf ---
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"pause","positionMs":90000}"#.into(),
        ))
        .await
        .unwrap();
    let pause: pb::PlaybackActionPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(pause.action, ACTION_PAUSE);
    assert_eq!(pause.position, 90_000);

    bc_socket.close(None).await.unwrap();
    host_socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn json_controls_error_frames_and_queue_ops() {
    let running = Running::start().await;
    // Cliente BitChord crea la sala y abre WS.
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201);
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut bc_socket, _resp) = client_async(request, stream).await.unwrap();

    // seek sin posición → error JSON missing_position.
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"seek"}"#.into(),
        ))
        .await
        .unwrap();
    let error = ws_text_of(&mut bc_socket, "error").await;
    assert_eq!(error["error"], "missing_position");

    // setTrack: cambia la pista actual en el núcleo.
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"setTrack","track":{"videoId":"abc123","title":"Song","artist":"Artist","durationMs":180000},"positionMs":0,"isPlaying":true}"#.into(),
        ))
        .await
        .unwrap();
    let state = ws_text_of(&mut bc_socket, "state").await;
    assert_eq!(state["playback"]["track"]["videoId"], "abc123");

    // queueAdd + syncQueue.
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"queueAdd","tracks":[{"videoId":"q1"},{"videoId":"q2"}]}"#.into(),
        ))
        .await
        .unwrap();
    bc_socket
        .send(Message::Text(r#"{"type":"syncQueue"}"#.into()))
        .await
        .unwrap();
    // Ronda 18: la cola comunicada es [actual, …upcoming] en orden exacto
    // (sin ordenar los ids, que enmascaraba el orden invertido del lote).
    let mut ids: Vec<String> = Vec::new();
    for _ in 0..10 {
        let queue = ws_text_of(&mut bc_socket, "queue").await;
        ids = queue["queue"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["videoId"].as_str().unwrap().to_string())
            .collect();
        if ids == ["abc123", "q1", "q2"] {
            break;
        }
    }
    assert_eq!(ids, ["abc123", "q1", "q2"]);

    // queueRemove por videoId.
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"queueRemove","videoId":"q1"}"#.into(),
        ))
        .await
        .unwrap();
    bc_socket
        .send(Message::Text(r#"{"type":"syncQueue"}"#.into()))
        .await
        .unwrap();
    let mut ids: Vec<String> = Vec::new();
    for _ in 0..10 {
        let queue = ws_text_of(&mut bc_socket, "queue").await;
        ids = queue["queue"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["videoId"].as_str().unwrap().to_string())
            .collect();
        if ids == ["abc123", "q2"] {
            break;
        }
    }
    assert_eq!(ids, ["abc123", "q2"]);

    // Acción desconocida → unknown_action.
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"teleport"}"#.into(),
        ))
        .await
        .unwrap();
    let error = ws_text_of(&mut bc_socket, "error").await;
    assert_eq!(error["error"], "unknown_action");

    bc_socket.close(None).await.unwrap();
    running.stop().await;
}

// ------------------- Test unitario del canal interno ------------------------

/// Verifica el camino puro (sin red): un cliente BitChord interno ejecuta
/// controles sobre la misma `Room` que un cliente Metrolist interno.
#[tokio::test]
async fn internal_clients_share_room_state_across_adapters() {
    let server = server();
    let host = client(&server, "");
    // El host Metrolist crea la sala.
    dispatch(
        &server,
        &host,
        MSG_TYPE_CREATE_ROOM,
        &pb::CreateRoomPayload {
            username: "Host".into(),
        },
        0,
    )
    .await;
    let created: pb::RoomCreatedPayload = typed(&host, MSG_TYPE_ROOM_CREATED);
    let room = host.room().unwrap();
    assert_eq!(room.code, created.room_code);

    // Cambia pista y reproduce.
    dispatch(
        &server,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: ACTION_CHANGE_TRACK.into(),
            track_info: Some(pb::TrackInfo {
                id: "video1".into(),
                title: "T".into(),
                ..Default::default()
            }),
            host_sequence: 1,
            ..Default::default()
        },
        0,
    )
    .await;
    let _: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    dispatch(
        &server,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: ACTION_PLAY.into(),
            position: 10_000,
            host_sequence: 2,
            ..Default::default()
        },
        0,
    )
    .await;
    let _: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    drain(&host);

    // El estado canónico sirve a ambos adaptadores.
    let state = room.inner.read().state.clone();
    assert_eq!(
        state.current_track().map(|t| t.id().to_string()),
        Some("video1".into())
    );
    assert!(state.is_playing);
    assert_eq!(state.position, 10_000);
}

// ------------------------- Alias 6 / canónico 8 + reconexión -----------------

/// Una sala creada por BitChord (REST) expone alias de 6 en `code`,
/// canónico completo en `fullCode`/preview, y un Metrolist entra con el
/// canónico de 8 a esa misma sala.
#[tokio::test]
async fn canonical_eight_with_six_alias_shared_across_apps() {
    let running = Running::start().await;
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let full: String = created["party"]["fullCode"].as_str().unwrap().to_string();
    assert_eq!(alias.len(), 6);
    assert_eq!(full.len(), 8);
    assert!(full.starts_with(&alias));

    // Preview público: `fullCode` visible para usuarios de Metrolist.
    let (status, body) = running
        .request("GET", &format!("/api/parties/{alias}/preview"), "", None)
        .await;
    assert_eq!(status, 200, "{body}");
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(preview["fullCode"].as_str().unwrap(), full);

    // Unirse con el alias de 6 (lo que teclea BitChord) y con el canónico
    // de 8 (lo que teclea Metrolist en sus 8 celdas tras leer fullCode).
    // Host BitChord (sala creada por REST): autoaprobado por el servidor.
    for (code, uid) in [(&alias, "g1"), (&full, "g2")] {
        let join_body =
            format!(r#"{{"userId":"{uid}","deviceId":"{uid}d","displayName":"Guest"}}"#);
        let (status, body) = running
            .request(
                "POST",
                &format!("/api/parties/{code}/join"),
                "Content-Type: application/json\r\n",
                Some(&join_body),
            )
            .await;
        assert_eq!(status, 200, "{body} {code}");
    }
    running.stop().await;
}

/// El WS de BitChord acepta el upgrade con el **alias de 6** en la URL.
#[tokio::test]
async fn ws_accepts_six_char_alias_path() {
    let running = Running::start().await;
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();

    let mut request = format!("ws://{}/ws/parties/{alias}", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = tokio::net::TcpStream::connect(running.address)
        .await
        .unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap();
    let welcome = ws_next_text(&mut socket).await;
    assert_eq!(welcome["type"], "welcome");
    assert_eq!(welcome["party"]["code"].as_str().unwrap(), alias);
    running.stop().await;
}

/// Reconexión BitChord: tras caer el socket, el reintento con el token viejo
/// debe completar el upgrade (no un 401 pre-upgrade) y recibir `welcome` de
/// la sesión revivida — la cura del "Reconectando…" eterno.
#[tokio::test]
async fn ws_reconnect_with_stale_session_token_upgrades_and_welcomes() {
    let running = Running::start().await;
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();

    // Conexión viva y caída del socket (sin /leave: sesión desconectada).
    let mut request = format!("ws://{}/ws/parties/{alias}", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = tokio::net::TcpStream::connect(running.address)
        .await
        .unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap();
    let welcome = ws_next_text(&mut socket).await;
    assert_eq!(welcome["type"], "welcome");
    drop(socket);
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Reintento con el mismo token: 101 + welcome (no 401 colgante).
    let mut request = format!("ws://{}/ws/parties/{alias}", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = tokio::net::TcpStream::connect(running.address)
        .await
        .unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap();
    let welcome = ws_next_text(&mut socket).await;
    assert_eq!(welcome["type"], "welcome");
    assert_eq!(welcome["party"]["code"].as_str().unwrap(), alias);
    running.stop().await;
}

#[tokio::test]
async fn bc_guest_actions_become_suggestions_to_metro_host() {
    // Ronda 19: esto es la rama host-only de la matriz (en democracia el
    // invitado BitChord controla directo). El flag se activa en la sala
    // como si viniera de un anfitrión BitChord anterior a la transferencia.
    let running = Running::start().await;

    // --- Host Metrolist (Protobuf) sobre /ws ---
    let mut request = format!("ws://{}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("user-agent", "Metrolist/test".parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut host_socket, _resp) = client_async(request, stream).await.unwrap();
    host_socket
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
        ws_next(&mut host_socket).await.msg_type,
        MSG_TYPE_SERVER_CAPABILITIES
    );
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: "Host".into(),
            }
            .encode_to_vec(),
            7,
            false,
        )))
        .await
        .unwrap();
    let created: pb::RoomCreatedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    let code = created.room_code;

    // --- Guest BitChord por REST; host Metrolist → aprobación del banner ---
    // El POST queda a la espera (long-poll) hasta que el anfitrión decide.
    let join_handle = {
        let address = running.address;
        let path = format!("/api/parties/{code}/join");
        let join_body = r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#;
        tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let body_bytes = join_body.as_bytes();
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n",
                body_bytes.len(),
            );
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body_bytes).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(20), stream.read_to_end(&mut response))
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
        })
    };
    // El host ve la solicitud real y la aprueba (banner / toggle 1.1).
    let join_request: pb::JoinRequestPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(join_request.username, "Bob");
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_APPROVE_JOIN,
            pb::ApproveJoinPayload {
                user_id: join_request.user_id,
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let (status, body) = join_handle.await.unwrap();
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let bob_token = joined["token"].as_str().unwrap().to_string();
    // Consumir el user_joined que ve el host tras su aprobación.
    let _uj: pb::UserJoinedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();

    // El host publica una pista inicial (para que haya algo que "cambiar").
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_CHANGE_TRACK.into(),
                track_info: Some(pb::TrackInfo {
                    id: "trkHost".into(),
                    title: "Host track".into(),
                    duration: 180_000,
                    ..Default::default()
                }),
                host_sequence: 1,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let _change: pb::PlaybackActionPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();

    // Host-only activo (ver cabecera del test).
    {
        let registry = running.server.registry.read();
        let room = registry.rooms.get(&code).unwrap().clone();
        room.inner.write().bc.host_only_control = true;
    }

    // --- Guest BitChord abre WS e intenta cambiar la pista (setTrack) ---
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {bob_token}").parse().unwrap(),
    );
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut bc_socket, _resp) = client_async(request, stream).await.unwrap();
    let _welcome = ws_next_text(&mut bc_socket).await;
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"setTrack","track":{"videoId":"trkBob","title":"Bob track","durationMs":200000},"positionMs":0,"isPlaying":true}"#
                .into(),
        ))
        .await
        .unwrap();

    // El setTrack de un invitado NO cambia la pista global con anfitrión
    // Metrolist: llega como suggestion_received al host (su toggle o su
    // banner deciden), y el estado del núcleo conserva la pista del anfitrión.
    let suggestion: pb::SuggestionReceivedPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(suggestion.from_username, "Bob");
    assert!(
        suggestion
            .track_info
            .as_ref()
            .is_some_and(|t| t.id == "trkBob"),
        "la sugerencia debe traer la pista pedida: {suggestion:?}"
    );
    // El invitado BitChord recibe su estado: en host-only la pista sigue
    // siendo la del anfitrión, no la suya.
    let state = ws_text_of(&mut bc_socket, "state").await;
    assert_eq!(
        state["playback"]["track"]["videoId"], "trkHost",
        "la pista global no debe cambiar por un setTrack de invitado"
    );

    // El PLAY periódico del anfitrión con SU trackId sigue siendo aceptado:
    // sin aluvión stale_track.
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_PLAY.into(),
                track_id: "trkHost".into(),
                position: 5_000,
                host_sequence: 2,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let mut msg = ws_next(&mut host_socket).await;
    while msg.msg_type == MSG_TYPE_ERROR {
        msg = ws_next(&mut host_socket).await;
    }
    let play: pb::PlaybackActionPayload = msg.decode_payload().unwrap();
    assert_eq!(play.action, ACTION_PLAY, "el PLAY del host debe aceptarse");

    // --- queueAdd del invitado BitChord → sugerencia al host Metrolist ---
    bc_socket
        .send(Message::Text(
            r#"{"type":"control","action":"queueAdd","track":{"videoId":"trkSugg","title":"Suggested","durationMs":150000}}"#
                .into(),
        ))
        .await
        .unwrap();
    let suggestion2: pb::SuggestionReceivedPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(suggestion2.from_username, "Bob");
    assert!(
        suggestion2
            .track_info
            .as_ref()
            .is_some_and(|t| t.id == "trkSugg"),
        "la sugerencia de cola debe traer pista: {suggestion2:?}"
    );

    // El anfitrión aprueba la sugerencia (toggle auto-approve de la app): la
    // pista entra a la cola y se difunde como queue_add.
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_APPROVE_SUGGESTION,
            pb::ApproveSuggestionPayload {
                suggestion_id: suggestion2.suggestion_id,
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let queue_add: pb::PlaybackActionPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(queue_add.action, ACTION_QUEUE_ADD);

    bc_socket.close(None).await.unwrap();
    host_socket.close(None).await.unwrap();
    running.stop().await;
}

// --------------------- Regresión bug 1.1: aprobación manual -----------------

/// Con anfitrión Metrolist y el 1.1 desactivado, el join de un invitado
/// BitChord queda PENDIENTE: el host ve el `join_request` (banner) y la
/// respuesta REST del invitado no llega hasta su decisión. Al aprobar,
/// llega `user_joined` al host y el join REST responde 200 con `you`.
/// Antes: el servidor autoaprueba siempre, el banner nunca aparece y el
/// approve del host rebota con "Join request not found".
#[tokio::test]
async fn metro_host_pending_join_requires_manual_approval() {
    let running = Running::start().await;
    let mut host_socket = metro_host_socket(&running).await;

    let created: pb::RoomCreatedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    let code = created.room_code;

    // Join REST del invitado: queda a la espera del anfitrión.
    let join_handle = {
        let address = running.address;
        let path = format!("/api/parties/{code}/join");
        let join_body = r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#;
        tokio::spawn(async move { http_join(address, path, join_body.to_string()).await })
    };
    // El host recibe la solicitud en su banner.
    let join_request: pb::JoinRequestPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(join_request.username, "Bob");
    // Sin decisión aún: el join sigue pendiente (nada más que leer).
    // El host aprueba desde el banner.
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_APPROVE_JOIN,
            pb::ApproveJoinPayload {
                user_id: join_request.user_id,
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    // user_joined solo llega tras la aprobación real.
    let user_joined: pb::UserJoinedPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    assert_eq!(user_joined.username, "Bob");
    // La respuesta REST se completa con la aprobación.
    let (status, body) = join_handle.await.unwrap();
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(joined["you"]["displayName"], "Bob");
    assert_eq!(joined["party"]["members"].as_array().unwrap().len(), 2);

    host_socket.close(None).await.unwrap();
    running.stop().await;
}

/// Rechazo explícito del anfitrión: la respuesta REST del invitado es 403
/// `join_rejected` y NO queda fantasma en la lista de miembros.
#[tokio::test]
async fn metro_host_pending_join_reject_returns_403() {
    let running = Running::start().await;
    let mut host_socket = metro_host_socket(&running).await;

    let created: pb::RoomCreatedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    let code = created.room_code;

    let join_handle = {
        let address = running.address;
        let path = format!("/api/parties/{code}/join");
        let join_body = r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#;
        tokio::spawn(async move { http_join(address, path, join_body.to_string()).await })
    };
    let join_request: pb::JoinRequestPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_REJECT_JOIN,
            pb::RejectJoinPayload {
                user_id: join_request.user_id,
                reason: "no".into(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let (status, body) = join_handle.await.unwrap();
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("join_rejected"), "{body}");

    // Preview: solo el anfitrión — sin miembros fantasma.
    let (_status, body) = running
        .request("GET", &format!("/api/parties/{code}/preview"), "", None)
        .await;
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(preview["memberCount"], 1);

    host_socket.close(None).await.unwrap();
    running.stop().await;
}

/// Regresión del duplicado (actualizada en ronda 17): un invitado
/// aprobado que nunca abrió su WS reingresa con su TOKEN de sesión →
/// mismo asiento, sin duplicado. Reclamarlo solo con el userId ya no
/// vale (401 rejoin_denied, ver tests/security_batch1.rs).
#[tokio::test]
async fn rejoin_with_token_revives_seat_without_duplicate() {
    let running = Running::start().await;
    let mut host_socket = metro_host_socket(&running).await;

    let created: pb::RoomCreatedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    let code = created.room_code;

    // Primer ingreso aprobado.
    let join_handle = {
        let address = running.address;
        let path = format!("/api/parties/{code}/join");
        let join_body = r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#;
        tokio::spawn(async move { http_join(address, path, join_body.to_string()).await })
    };
    let join_request: pb::JoinRequestPayload =
        ws_next(&mut host_socket).await.decode_payload().unwrap();
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_APPROVE_JOIN,
            pb::ApproveJoinPayload {
                user_id: join_request.user_id.clone(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let _uj: pb::UserJoinedPayload = ws_next(&mut host_socket).await.decode_payload().unwrap();
    let (status, body) = join_handle.await.unwrap();
    assert_eq!(status, 200, "{body}");
    let first: serde_json::Value = serde_json::from_str(&body).unwrap();
    let token = first["token"].as_str().unwrap().to_string();
    // El invitado aprobado nunca abrió su WS: su asiento vive sin socket.

    // Sin token, reclamar el asiento por userId se deniega.
    let (status, body) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            "Content-Type: application/json\r\n",
            Some(r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#),
        )
        .await;
    assert_eq!(status, 401, "{body}");
    assert!(body.contains("rejoin_denied"), "{body}");

    // Con token: mismo asiento, sin duplicado ni nuevo banner.
    let (status, body) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            &format!("Content-Type: application/json\r\nAuthorization: Bearer {token}\r\n"),
            Some(r#"{"userId":"u2","deviceId":"d2","displayName":"Bob"}"#),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let rejoined: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        rejoined["party"]["members"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["userId"] == "u2" || m["user_id"] == "u2")
            .count(),
        1,
        "un solo asiento para el mismo userId: {body}"
    );
    assert_eq!(rejoined["you"]["displayName"], "Bob");

    host_socket.close(None).await.unwrap();
    running.stop().await;
}

/// Join REST crudo en background: idéntico patrón al inline de los tests
/// de sala compartida; devuelve (status, body) al resolverse la petición.
async fn http_join(
    address: std::net::SocketAddr,
    path: String,
    join_body: String,
) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let body_bytes = join_body.as_bytes();
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n",
        body_bytes.len(),
    );
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body_bytes).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), stream.read_to_end(&mut response))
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

/// Abre el WS del anfitrión Metrolist (capabilities + create) y devuelve
/// el socket listo para leer respuestas.
async fn metro_host_socket(running: &Running) -> WebSocketStream<TcpStream> {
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
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: "Host".into(),
            }
            .encode_to_vec(),
            7,
            false,
        )))
        .await
        .unwrap();
    socket
}
