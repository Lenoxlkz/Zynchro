//! Regresiones del lote 1 de seguridad/disponibilidad (ronda 17):
//! deadlock al re-sugerir, kick BitChord solo-host, suplantación por
//! userId/memberId, preview sin userId, salas REST huérfanas con TTL y
//! límite por fuente, y cuerpo HTTP con cota en streaming.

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

fn server() -> Arc<Server> {
    Server::new(
        zynchro::config::Config::from_lookup(|_| None).unwrap(),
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
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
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
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timeout esperando trama (¿deadlock?)")
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = message {
            return wire::decode_request(bytes).unwrap();
        }
    }
}

async fn ws_type(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> wire::DecodedRequest {
    for _ in 0..30 {
        let frame = ws_next(socket).await;
        if frame.msg_type == kind {
            return frame;
        }
    }
    panic!("frame {kind} no llegó");
}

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

async fn send_pb<M: prost::Message>(
    socket: &mut WebSocketStream<TcpStream>,
    kind: &str,
    payload: &M,
) {
    socket
        .send(Message::Binary(wire::encode_envelope(
            kind,
            payload.encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
}

/// 1. Deadlock: sugerencia pendiente + pista encolada por otra vía +
/// re-sugerir la misma pista no congela la sala y avisa como aprobada.
#[tokio::test]
async fn suggest_again_after_queued_does_not_deadlock() {
    let running = Running::start().await;
    let mut host = metro_socket(&running).await;
    send_pb(
        &mut host,
        MSG_TYPE_CREATE_ROOM,
        &pb::CreateRoomPayload {
            username: "Host".into(),
        },
    )
    .await;
    let created: pb::RoomCreatedPayload = ws_type(&mut host, MSG_TYPE_ROOM_CREATED)
        .await
        .decode_payload()
        .unwrap();
    let mut guest = metro_socket(&running).await;
    send_pb(
        &mut guest,
        MSG_TYPE_JOIN_ROOM,
        &pb::JoinRoomPayload {
            room_code: created.room_code.clone(),
            username: "Guest".into(),
        },
    )
    .await;
    let req: pb::JoinRequestPayload = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST)
        .await
        .decode_payload()
        .unwrap();
    send_pb(
        &mut host,
        MSG_TYPE_APPROVE_JOIN,
        &pb::ApproveJoinPayload {
            user_id: req.user_id,
        },
    )
    .await;
    let _ = ws_type(&mut guest, MSG_TYPE_JOIN_APPROVED).await;

    let track = pb::TrackInfo {
        id: "trkX".into(),
        title: "X".into(),
        duration: 1000,
        ..Default::default()
    };
    // Sugerencia pendiente del invitado.
    send_pb(
        &mut guest,
        MSG_TYPE_SUGGEST_TRACK,
        &pb::SuggestTrackPayload {
            track_info: Some(track.clone()),
        },
    )
    .await;
    let _ = ws_type(&mut host, MSG_TYPE_SUGGESTION_RECEIVED).await;
    // El host encola la misma pista por otra vía (sin aprobar la sugerencia).
    send_pb(
        &mut host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: "queue_add".into(),
            track_info: Some(track.clone()),
            ..Default::default()
        },
    )
    .await;
    let _ = ws_type(&mut host, MSG_TYPE_SYNC_PLAYBACK).await;
    // Re-sugerir: antes interbloqueaba la sala para siempre.
    send_pb(
        &mut guest,
        MSG_TYPE_SUGGEST_TRACK,
        &pb::SuggestTrackPayload {
            track_info: Some(track),
        },
    )
    .await;
    let notice = tokio::time::timeout(
        Duration::from_secs(3),
        ws_type(&mut guest, MSG_TYPE_SUGGESTION_APPROVED),
    )
    .await
    .expect("la re-sugerencia no debe colgar la sala");
    assert_eq!(notice.msg_type, MSG_TYPE_SUGGESTION_APPROVED);
    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

async fn bc_create(running: &Running, name: &str) -> (String, String, serde_json::Value) {
    let body = serde_json::json!({"userId":"u1","deviceId":"d1","displayName":name});
    let (status, text) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(&body.to_string()),
        )
        .await;
    assert_eq!(status, 201, "{text}");
    let created: serde_json::Value = serde_json::from_str(&text).unwrap();
    (
        created["code"].as_str().unwrap().to_string(),
        created["token"].as_str().unwrap().to_string(),
        created,
    )
}

async fn bc_join(
    running: &Running,
    code: &str,
    user_id: &str,
    name: &str,
    token: Option<&str>,
) -> (u16, String) {
    let body = serde_json::json!({"userId":user_id,"deviceId":"d","displayName":name});
    let auth = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
    running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            &format!("Content-Type: application/json\r\n{auth}"),
            Some(&body.to_string()),
        )
        .await
}

async fn bc_socket(running: &Running, code: &str, token: &str) -> WebSocketStream<TcpStream> {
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

async fn text_next(socket: &mut WebSocketStream<TcpStream>) -> serde_json::Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timeout esperando frame JSON")
            .unwrap()
            .unwrap();
        if let Message::Text(text) = message {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

async fn text_of(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> serde_json::Value {
    for _ in 0..40 {
        let frame = text_next(socket).await;
        if frame["t"] == kind || frame["type"] == kind {
            return frame;
        }
    }
    panic!("frame {kind} no llegó");
}

/// 2+3. Kick solo host; rejoin BitChord exige token; preview sin userId.
#[tokio::test]
async fn bitchord_kick_host_only_and_rejoin_requires_token() {
    let running = Running::start().await;
    let (code, host_token, created) = bc_create(&running, "Alice").await;
    let host_user_id = created["you"]["userId"].as_str().unwrap().to_string();
    let mut host = bc_socket(&running, &code, &host_token).await;
    let _ = text_of(&mut host, "welcome").await;

    let (status, body) = bc_join(&running, &code, "u2", "Bob", None).await;
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let bob_token = joined["token"].as_str().unwrap().to_string();
    let mut bob = bc_socket(&running, &code, &bob_token).await;
    let _ = text_of(&mut bob, "welcome").await;
    let (status, body) = bc_join(&running, &code, "u3", "Cara", None).await;
    assert_eq!(status, 200, "{body}");

    // Preview público sin userId/memberId.
    let (status, body) = running
        .request("GET", &format!("/api/parties/{code}/preview"), "", None)
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(!body.contains("userId"), "preview filtra userId: {body}");
    assert!(
        !body.contains("memberId"),
        "preview filtra memberId: {body}"
    );
    assert!(body.contains("displayName"), "{body}");

    // Suplantación: reclamar el asiento de Bob (vivo) sin token → 401.
    let (status, body) = bc_join(&running, &code, "u2", "Eve", None).await;
    assert_eq!(status, 401, "{body}");
    assert!(body.contains("rejoin_denied"), "{body}");
    // Suplantación del anfitrión sin token → 401.
    let (status, body) = bc_join(&running, &code, &host_user_id, "Eve", None).await;
    assert_eq!(status, 401, "{body}");
    // Rejoin legítimo con token → 200, mismo asiento.
    let (status, body) = bc_join(&running, &code, "u2", "Bob", Some(&bob_token)).await;
    assert_eq!(status, 200, "{body}");

    // Bob (invitado) intenta expulsar al host y a Cara: host_only, nadie cae.
    for target in [host_user_id.as_str(), "u3"] {
        bob.send(Message::Text(
            serde_json::json!({"type":"control","action":"kick","userId":target})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let error = text_of(&mut bob, "error").await;
        assert_eq!(error["error"], "host_only", "{error}");
    }
    let (status, body) = running
        .request("GET", &format!("/api/parties/{code}/preview"), "", None)
        .await;
    assert_eq!(status, 200);
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(preview["memberCount"], 3, "{body}");

    // El host sí expulsa a Bob y Bob recibe bye kicked.
    host.send(Message::Text(
        serde_json::json!({"type":"control","action":"kick","userId":"u2"})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let bye = text_of(&mut bob, "bye").await;
    assert_eq!(bye["reason"], "kicked", "{bye}");

    host.close(None).await.ok();
    running.stop().await;
}

/// 3. Mochy: memberId no suplanta al host ni a un invitado vivo; el
/// reingreso de un invitado desconectado sigue funcionando; hostKey rota
/// al transferir y la clave vieja deja de servir.
#[tokio::test]
async fn mochy_member_id_cannot_impersonate_and_host_key_rotates() {
    let running = Running::start().await;
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(r#"{"size":6,"roomBased":false,"name":"Host"}"#),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();

    async fn mochy_socket(running: &Running, code: &str) -> WebSocketStream<TcpStream> {
        let mut request = format!("ws://{}/l2g/rooms/{code}/ws", running.address)
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("user-agent", "Mochy/test".parse().unwrap());
        let stream = TcpStream::connect(running.address).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (socket, _resp) = client_async(request, stream).await.unwrap();
        socket
    }
    async fn hello(
        socket: &mut WebSocketStream<TcpStream>,
        frame: serde_json::Value,
    ) -> serde_json::Value {
        socket
            .send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        text_of(socket, "welcome").await
    }

    let mut host = mochy_socket(&running, &code).await;
    let welcome = hello(
        &mut host,
        serde_json::json!({"t":"hello","v":1,"name":"Host","hostKey":host_key}),
    )
    .await;
    assert_eq!(welcome["you"]["host"], true, "{welcome}");
    let host_id = welcome["you"]["memberId"].as_str().unwrap().to_string();

    let mut guest = mochy_socket(&running, &code).await;
    let welcome = hello(
        &mut guest,
        serde_json::json!({"t":"hello","v":1,"name":"Guest"}),
    )
    .await;
    let guest_id = welcome["you"]["memberId"].as_str().unwrap().to_string();
    assert_eq!(welcome["you"]["host"], false);

    // Suplantar al host vivo con su memberId: entra como invitado nuevo.
    let mut eve = mochy_socket(&running, &code).await;
    let welcome = hello(
        &mut eve,
        serde_json::json!({"t":"hello","v":1,"name":"Eve","memberId":host_id}),
    )
    .await;
    assert_eq!(welcome["you"]["host"], false, "{welcome}");
    assert_ne!(welcome["you"]["memberId"].as_str().unwrap(), host_id);
    eve.close(None).await.ok();
    // Suplantar al invitado vivo: tampoco hereda su asiento.
    let mut eve2 = mochy_socket(&running, &code).await;
    let welcome = hello(
        &mut eve2,
        serde_json::json!({"t":"hello","v":1,"name":"Eve2","memberId":guest_id}),
    )
    .await;
    assert_ne!(welcome["you"]["memberId"].as_str().unwrap(), guest_id);
    eve2.close(None).await.ok();

    // Invitado desconectado: reingreso cómodo con memberId, mismo asiento.
    guest.close(None).await.ok();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut guest2 = mochy_socket(&running, &code).await;
    let welcome = hello(
        &mut guest2,
        serde_json::json!({"t":"hello","v":1,"name":"Guest","memberId":guest_id}),
    )
    .await;
    assert_eq!(welcome["you"]["memberId"].as_str().unwrap(), guest_id);
    assert_eq!(welcome["you"]["host"], false);

    // Transferir al invitado: recibe frame host con clave NUEVA.
    host.send(Message::Text(
        serde_json::json!({"t":"transfer","memberId":guest_id})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let host_frame = text_of(&mut guest2, "host").await;
    let new_key = host_frame["hostKey"].as_str().unwrap().to_string();
    assert!(!new_key.is_empty());
    assert_ne!(new_key, host_key);

    // La clave vieja ya no reclama el host.
    let mut eve3 = mochy_socket(&running, &code).await;
    let welcome = hello(
        &mut eve3,
        serde_json::json!({"t":"hello","v":1,"name":"Eve3","hostKey":host_key}),
    )
    .await;
    assert_eq!(welcome["you"]["host"], false, "{welcome}");
    eve3.close(None).await.ok();

    host.close(None).await.ok();
    guest2.close(None).await.ok();
    running.stop().await;
}

/// 5. Sala REST abandonada expira por TTL; límite de creación por fuente.
#[tokio::test]
async fn rest_seat_ttl_and_room_create_rate_limit() {
    let running = Running::start().await;
    let (code, _token, _created) = bc_create(&running, "Alice").await;
    // Sin abrir el WS, pasado el TTL el asiento se libera y la sala muere.
    running
        .server
        .cleanup_rest_seats_once(std::time::Instant::now() + REST_SEAT_TTL + Duration::from_secs(1))
        .await;
    let (status, _body) = running
        .request("GET", &format!("/api/parties/{code}/preview"), "", None)
        .await;
    assert_eq!(status, 404);
    running.stop().await;

    // Límite por fuente: 10 creaciones/min; la 11ª se rechaza (antes el
    // pseudo-cliente REST iba con source vacío y saltaba el límite).
    let running = Running::start().await;
    for i in 0..MAX_ROOM_CREATES_PER_SOURCE {
        let body = serde_json::json!({"userId":format!("u{i}"),"deviceId":"d","displayName":"A"});
        let (status, text) = running
            .request(
                "POST",
                "/api/parties",
                "Content-Type: application/json\r\n",
                Some(&body.to_string()),
            )
            .await;
        assert_eq!(status, 201, "creación {i}: {text}");
    }
    let body = serde_json::json!({"userId":"ux","deviceId":"d","displayName":"A"});
    let (status, text) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(&body.to_string()),
        )
        .await;
    assert_ne!(status, 201, "la 11ª creación debe rechazarse: {text}");
    running.stop().await;

    // Mochy comparte el límite por fuente.
    let running = Running::start().await;
    for i in 0..MAX_ROOM_CREATES_PER_SOURCE {
        let (status, text) = running
            .request(
                "POST",
                "/l2g/rooms",
                "Content-Type: application/json\r\n",
                Some(r#"{"size":4,"roomBased":false,"name":"H"}"#),
            )
            .await;
        assert_eq!(status, 201, "creación l2g {i}: {text}");
    }
    let (status, text) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(r#"{"size":4,"roomBased":false,"name":"H"}"#),
        )
        .await;
    assert_ne!(status, 201, "la 11ª sala l2g debe rechazarse: {text}");
    running.stop().await;
}

/// 6. Cuerpo HTTP con cota en streaming: Content-Length declarado mayor
/// que el límite y chunked que supera el límite reciben 413 sin esperar
/// a colectar el cuerpo entero.
#[tokio::test]
async fn http_body_limit_enforced_while_streaming() {
    let running = Running::start().await;
    // Content-Length enorme, cuerpo nunca enviado: 413 inmediato.
    let mut stream = TcpStream::connect(running.address).await.unwrap();
    stream
        .write_all(
            format!(
                "POST /api/parties HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: 1000000\r\nConnection: close\r\n\r\n",
                running.address
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
        .await
        .expect("413 sin esperar el cuerpo")
        .unwrap();
    assert!(
        String::from_utf8_lossy(&response).contains("413"),
        "{}",
        String::from_utf8_lossy(&response)
    );

    // Chunked: un chunk que ya supera el límite, sin chunk final: 413.
    let mut stream = TcpStream::connect(running.address).await.unwrap();
    let chunk = "x".repeat(20_000);
    stream
        .write_all(
            format!(
                "POST /l2g/rooms HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n",
                running.address,
                chunk.len(),
                chunk
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
        .await
        .expect("413 chunked sin esperar el final")
        .unwrap();
    assert!(
        String::from_utf8_lossy(&response).contains("413"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    running.stop().await;
}
