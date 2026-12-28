//! Tests de integración de los controles nativos BitChord (fase 2):
//! `setMaxMembers`/`roomLimits`, `kick`, `setAutoplay`, frame `welcome` al
//! conectar y límite efectivo de miembros aplicado por el núcleo.

use futures_util::{SinkExt, StreamExt};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use zynchro::{policy::UaPolicy, server::Server, store::Store};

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

async fn ws_next_text(socket: &mut WebSocketStream<TcpStream>) -> serde_json::Value {
    loop {
        // 12 s: los notify del núcleo (ronda 13) pueden intercalar varios
        // state/queue entre el cambio y su eco definitivo.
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

/// Lee frames hasta encontrar uno del tipo pedido.
async fn ws_text_of(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> serde_json::Value {
    loop {
        let frame = ws_next_text(socket).await;
        if frame["type"] == kind {
            return frame;
        }
    }
}

/// Crea una sala y devuelve (código, token) con WS conectado.
async fn party_and_socket(
    running: &Running,
    name: &str,
    max_members: Option<i64>,
) -> (String, String, WebSocketStream<TcpStream>) {
    let mut create_body = serde_json::json!({
        "userId": "u1",
        "deviceId": "d1",
        "displayName": name,
    });
    if let Some(max) = max_members {
        create_body["maxMembers"] = serde_json::json!(max);
    }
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
    assert_eq!(created["party"]["maxMembers"], max_members.unwrap_or(5));
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (socket, _resp) = client_async(request, stream).await.unwrap();
    (code, token, socket)
}

/// Abre un WS BitChord a la sala con el token dado (p. ej. de un join).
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

#[tokio::test]
async fn welcome_frame_on_connect_and_heartbeat_visible() {
    let running = Running::start().await;
    let (_code, _token, mut socket) = party_and_socket(&running, "Alice", None).await;
    // El primer frame tras el handshake debe ser `welcome`.
    let welcome = tokio::time::timeout(Duration::from_secs(2), ws_text_of(&mut socket, "welcome"))
        .await
        .expect("welcome dentro de 2s");
    assert_eq!(welcome["you"]["displayName"], "Alice");
    assert!(welcome["party"]["members"].as_array().unwrap().len() == 1);
    assert!(welcome["serverMs"].as_i64().unwrap() > 0);
    socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn set_max_members_and_room_limits_controls() {
    let running = Running::start().await;
    let (code, _token, mut socket) = party_and_socket(&running, "Alice", Some(4)).await;
    let _ = ws_text_of(&mut socket, "welcome").await;

    // setMaxMembers válido → members con maxMembers actualizado.
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"setMaxMembers","maxMembers":7}"#.into(),
        ))
        .await
        .unwrap();
    let members = ws_text_of(&mut socket, "members").await;
    assert_eq!(members["maxMembers"], 7);

    // roomLimits con hostOnlyControl → refleja el flag.
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"roomLimits","maxMembers":8,"hostOnlyControl":true}"#
                .into(),
        ))
        .await
        .unwrap();
    let members = ws_text_of(&mut socket, "members").await;
    assert_eq!(members["maxMembers"], 8);
    assert_eq!(members["hostOnlyControl"], true);

    // Fuera de rango → error validation.
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"setMaxMembers","maxMembers":99}"#.into(),
        ))
        .await
        .unwrap();
    let error = ws_text_of(&mut socket, "error").await;
    assert_eq!(error["error"], "invalid_capacity");

    // Sin campo → invalid_capacity (Go).
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"setMaxMembers"}"#.into(),
        ))
        .await
        .unwrap();
    let error = ws_text_of(&mut socket, "error").await;
    assert_eq!(error["error"], "invalid_capacity");

    // El límite se aplica en el núcleo: maxMembers=2 permite 1 join y
    // rechaza el segundo con party_full (409).
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"setMaxMembers","maxMembers":2}"#.into(),
        ))
        .await
        .unwrap();
    let _ = ws_text_of(&mut socket, "members").await;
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
    let join_body = r#"{"userId":"u3","deviceId":"d3","displayName":"Cara"}"#;
    let (status, body) = running
        .request(
            "POST",
            &path,
            "Content-Type: application/json\r\n",
            Some(join_body),
        )
        .await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("party_full"), "{body}");

    socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn kick_control_removes_guest_and_updates_members() {
    let running = Running::start().await;
    let (code, host_token, mut host_socket) = party_and_socket(&running, "Alice", None).await;
    let _ = ws_text_of(&mut host_socket, "welcome").await;

    // Guest BitChord se une y abre su WS.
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
    let bob_token = joined["token"].as_str().unwrap().to_string();
    let bob_user_id = joined["you"]["userId"].as_str().unwrap().to_string();
    let mut request = format!("ws://{}/ws/parties/{}", running.address, code)
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {bob_token}").parse().unwrap(),
    );
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut guest_socket, _resp) = client_async(request, stream).await.unwrap();
    let _ = ws_text_of(&mut guest_socket, "welcome").await;

    // Kick por userId: el huésped recibe bye y el host ve members con 1.
    let kick = serde_json::json!({
        "type": "control",
        "action": "kick",
        "userId": bob_user_id,
        "reason": "testing",
    });
    host_socket
        .send(Message::Text(kick.to_string().into()))
        .await
        .unwrap();
    // members final tras el kick: drena los frames members previos (p. ej.
    // el del user_joined del guest) y verifica el último estado.
    let mut members = serde_json::json!({});
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        let frame = ws_next_text(&mut host_socket).await;
        if frame["type"] == "members" {
            let count = frame["members"].as_array().map(|m| m.len()).unwrap_or(0);
            if count == 1 {
                members = frame;
                break;
            }
        }
    }
    assert_eq!(members["members"].as_array().unwrap().len(), 1);
    assert_eq!(members["members"][0]["displayName"], "Alice");

    // El token del expulsado ya no es válido para el WS.
    let path = format!("/ws/parties/{code}");
    let (status, body) = running
        .request(
            "GET",
            &path,
            &format!("Authorization: Bearer {bob_token}\r\n"),
            None,
        )
        .await;
    assert!(status == 400 || status == 401, "{status} {body}");
    let _ = host_token;

    host_socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn set_autoplay_control_updates_party_flag() {
    let running = Running::start().await;
    let (code, token, mut socket) = party_and_socket(&running, "Alice", None).await;
    let _ = ws_text_of(&mut socket, "welcome").await;
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"setAutoplay","enabled":true}"#.into(),
        ))
        .await
        .unwrap();
    // Ronda 25: setAutoplay difunde state (el cliente lee autoplay
    // del playback) + activity, no members.
    let state = ws_text_of(&mut socket, "state").await;
    assert_eq!(state["playback"]["autoplayEnabled"], true);

    // Sin enabled → error.
    socket
        .send(Message::Text(
            r#"{"type":"control","action":"setAutoplay"}"#.into(),
        ))
        .await
        .unwrap();
    let error = ws_text_of(&mut socket, "error").await;
    assert_eq!(error["error"], "invalid_autoplay");

    // El snapshot REST refleja la sala viva.
    let path = format!("/api/parties/{code}");
    let (status, body) = running
        .request(
            "GET",
            &path,
            &format!("Authorization: Bearer {token}\r\n"),
            None,
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let party: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(party["code"], code);

    socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn create_room_max_members_validation() {
    let running = Running::start().await;
    // maxMembers fuera de rango (99) → validation_error.
    let create_body = r#"{"userId":"u1","deviceId":"d1","displayName":"Alice","maxMembers":99}"#;
    let (status, body) = running
        .request(
            "POST",
            "/api/parties",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 422, "{body}");
    assert!(body.contains("maxMembers"), "{body}");
    running.stop().await;
}

#[tokio::test]
async fn set_host_only_control_toggles_flag_and_locks_guest() {
    let running = Running::start().await;
    let (code, _token, mut host) = party_and_socket(&running, "Alice", None).await;
    let _ = ws_text_of(&mut host, "welcome").await;

    // El toggle del frontend ("Solo yo controlo la música") manda
    // setHostOnlyControl+enabled: antes rebotaba con `Unknown action`.
    host.send(Message::Text(
        r#"{"type":"control","action":"setHostOnlyControl","enabled":true}"#.into(),
    ))
    .await
    .unwrap();
    let members = ws_text_of(&mut host, "members").await;
    assert_eq!(members["hostOnlyControl"], true);

    // Un invitado entra y queda bloqueado: su control rebota con host_only.
    let (status, body) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            "Content-Type: application/json\r\n",
            Some(r#"{"userId":"g1","deviceId":"gd","displayName":"Bob"}"#),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let guest_token = joined["token"].as_str().unwrap().to_string();
    let mut guest = bc_socket(&running, &code, &guest_token).await;
    let _ = ws_text_of(&mut guest, "welcome").await;
    guest
        .send(Message::Text(
            r#"{"type":"control","action":"pause","positionMs":0}"#.into(),
        ))
        .await
        .unwrap();
    let error = ws_text_of(&mut guest, "error").await;
    assert_eq!(error["error"], "host_only");

    // El host lo desactiva y el invitado vuelve a poder controlar. Antes se
    // leen los `members` pendientes (el join del invitado difundió uno con
    // el flag aún en true) para leer el definitivo.
    host.send(Message::Text(
        r#"{"type":"control","action":"setHostOnlyControl","enabled":false}"#.into(),
    ))
    .await
    .unwrap();
    let mut members = ws_text_of(&mut host, "members").await;
    while members["hostOnlyControl"] != false {
        members = ws_text_of(&mut host, "members").await;
    }
    guest
        .send(Message::Text(
            r#"{"type":"control","action":"pause","positionMs":0}"#.into(),
        ))
        .await
        .unwrap();
    let state = ws_text_of(&mut guest, "state").await;
    assert_eq!(state["playback"]["isPlaying"], false);

    // Sin enabled → invalid_control_policy (paridad con el Go).
    host.send(Message::Text(
        r#"{"type":"control","action":"setHostOnlyControl"}"#.into(),
    ))
    .await
    .unwrap();
    let error = ws_text_of(&mut host, "error").await;
    assert_eq!(error["error"], "invalid_control_policy");

    host.close(None).await.unwrap();
    guest.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn set_track_with_is_playing_follows_with_play() {
    let running = Running::start().await;
    let (_code, _token, mut host) = party_and_socket(&running, "Alice", None).await;
    let _ = ws_text_of(&mut host, "welcome").await;

    // El fin de canción del cliente BitChord publica setTrack+isPlaying:true
    // con la siguiente pista: el estado resultante debe quedar REPRODUCIENDO
    // (el CHANGE_TRACK del núcleo Metrolist siempre pausa, así que el
    // adaptador encadena un PLAY de seguimiento con la posición del frame).
    host.send(Message::Text(
        r#"{"type":"control","action":"setTrack","track":{"videoId":"next1","title":"Next","durationMs":200000},"positionMs":500,"isPlaying":true}"#
            .into(),
    ))
    .await
    .unwrap();
    // Ronda 13: el notify del núcleo tras el CHANGE_TRACK emite un estado
    // intermedio (en pausa); el PLAY encadenado emite el definitivo — se
    // leen estados hasta el que reproduce con la posición del frame.
    // Ronda 13: el notify del núcleo tras cada control emite estados
    // intermedios; el PLAY encadenado emite el definitivo. Se leen hasta
    // agotar la secuencia y se verifica sobre el último estado.
    let mut state = serde_json::Value::Null;
    let mut playing_seen = false;
    for _ in 0..30 {
        let f = tokio::time::timeout(Duration::from_millis(600), ws_next_text(&mut host)).await;
        match f {
            Ok(v) if v["type"] == "state" => {
                state = v;
                if state["playback"]["isPlaying"] == true {
                    playing_seen = true;
                    break;
                }
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
    assert!(playing_seen, "el PLAY encadenado debe reflejarse: {state}");
    assert_eq!(state["playback"]["track"]["videoId"], "next1");
    assert_eq!(state["playback"]["isPlaying"], true, "{state}");

    // Con isPlaying:false explícito la pista queda en pausa (sin el campo,
    // ronda 18, sonaría como el Go).
    host.send(Message::Text(
        r#"{"type":"control","action":"setTrack","track":{"videoId":"later","title":"Later","durationMs":200000},"positionMs":0,"isPlaying":false}"#
            .into(),
    ))
    .await
    .unwrap();
    let mut state = serde_json::Value::Null;
    for _ in 0..30 {
        let f = tokio::time::timeout(Duration::from_millis(600), ws_next_text(&mut host)).await;
        match f {
            Ok(v) if v["type"] == "state" => {
                state = v;
                if state["playback"]["track"]["videoId"] == "later" {
                    break;
                }
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
    assert_eq!(state["playback"]["track"]["videoId"], "later");
    assert_eq!(state["playback"]["isPlaying"], false, "{state}");

    host.close(None).await.unwrap();
    running.stop().await;
}
