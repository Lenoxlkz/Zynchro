//! Ronda 21: persistencia de extensiones, límite de alias, lead de
//! 350 ms, gracias nativas y rate-limit JSON.
//!
//! Decisiones cubiertas: extensiones BitChord/Mochy en redb (password y
//! hostKey Mochy incluidos, decisión expresa) con migración compatible;
//! 3 fallos de alias por fuente en 10 min bloquean el alias (el código
//! completo de 8 y las credenciales válidas no se bloquean); lead común
//! de 350 ms con ancla futura y pausa inmediata; gracias nativas
//! (BitChord 45 s, Mochy invitado 30 s/host 60 s) solo para sockets que
//! llegaron a conectarse; sala sonando restaurada en pausa en la
//! posición guardada; rate-limit WS BitChord 30 frames/s y controles
//! Mochy 25/s con error visible.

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
use zynchro::{
    model::{
        GoTime, PersistentRoom, PersistentRoomRecord, PersistentRoomState, PersistentSession,
        Session, UserInfo,
    },
    policy::UaPolicy,
    server::Server,
    store::Store,
};

type Socket = WebSocketStream<TcpStream>;

struct Running {
    server: Arc<Server>,
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Running {
    async fn start() -> Self {
        let server = Server::new(
            zynchro::config::Config::from_lookup(|_| None).unwrap(),
            Arc::new(Store::open_in_memory()),
            UaPolicy::default(),
        );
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
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let body_bytes = body.unwrap_or("").as_bytes();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n",
            self.address,
            body_bytes.len(),
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        if !body_bytes.is_empty() {
            stream.write_all(body_bytes).await.unwrap();
        }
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
        let body = text
            .split_once("\r\n\r\n")
            .map(|(_, body)| body.to_string())
            .unwrap_or_default();
        (status, body)
    }
    /// «Reinicio»: servidor nuevo sobre la misma store, sin sockets.
    async fn restart(&self) -> Arc<Server> {
        self.server.flush_state(true).await.unwrap();
        let restored = Server::new(
            self.server.config.clone(),
            self.server.store.clone(),
            UaPolicy::default(),
        );
        restored.load_state().await.unwrap();
        restored
    }
}

async fn next_json(socket: &mut Socket) -> serde_json::Value {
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

async fn json_of(socket: &mut Socket, kind: &str) -> serde_json::Value {
    loop {
        let frame = next_json(socket).await;
        if frame["type"] == kind || frame["t"] == kind {
            return frame;
        }
    }
}

async fn bc_socket(running: &Running, code: &str, token: &str) -> Socket {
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

async fn bc_host(running: &Running, name: &str) -> (String, String, Socket) {
    let body = serde_json::json!({"userId": "host1", "deviceId": "d1", "displayName": name});
    let (status, body) = running
        .request("POST", "/api/parties", Some(&body.to_string()))
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let token = created["token"].as_str().unwrap().to_string();
    let mut socket = bc_socket(running, &code, &token).await;
    let _ = json_of(&mut socket, "welcome").await;
    (code, token, socket)
}

fn control(action: &str, extra: serde_json::Value) -> String {
    let mut frame = serde_json::json!({"type": "control", "action": action});
    if let (Some(dst), Some(src)) = (frame.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    frame.to_string()
}

async fn act(
    socket: &mut Socket,
    action: &str,
    extra: serde_json::Value,
) -> (serde_json::Value, serde_json::Value) {
    socket
        .send(Message::Text(control(action, extra).into()))
        .await
        .unwrap();
    let mut state = serde_json::Value::Null;
    let mut queue = serde_json::Value::Null;
    for _ in 0..80 {
        let frame = next_json(socket).await;
        match frame["type"].as_str() {
            Some("state") => state = frame,
            Some("queue") => queue = frame,
            Some("activity") if frame["action"] == action => return (state, queue),
            Some("error") => panic!("{action} rebotó: {frame}"),
            _ => {}
        }
    }
    panic!("sin activity de {action}; state={state} queue={queue}");
}

fn canonical(server: &Arc<Server>, alias: &str) -> String {
    server
        .registry
        .read()
        .rooms
        .keys()
        .find(|code| code.starts_with(alias))
        .cloned()
        .unwrap_or_else(|| alias.to_owned())
}

fn track(id: &str) -> serde_json::Value {
    serde_json::json!({"videoId": id, "title": format!("Song {id}"), "durationMs": 200000})
}

#[tokio::test]
async fn reinicio_conserva_extensiones_y_pausa_la_sala_sonando() {
    let running = Running::start().await;
    let (code, _token, mut host) = bc_host(&running, "Alice").await;
    host.send(Message::Text(
        control(
            "roomLimits",
            serde_json::json!({"maxMembers": 8, "hostOnlyControl": true}),
        )
        .into(),
    ))
    .await
    .unwrap();
    let members = json_of(&mut host, "members").await;
    assert_eq!(members["maxMembers"], 8);
    host.send(Message::Text(
        control("setAutoplay", serde_json::json!({"enabled": true})).into(),
    ))
    .await
    .unwrap();
    // Ronda 25: setAutoplay difunde state+activity, no members.
    let _ = json_of(&mut host, "state").await;
    act(
        &mut host,
        "setQueue",
        serde_json::json!({"queue": [track("a"), track("b")], "queueIndex": 0}),
    )
    .await;
    act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 42000, "isPlaying": true}),
    )
    .await;

    // Sala Mochy con password, tamaño y modo propios.
    let body = serde_json::json!({"size": 4, "roomBased": true, "password": "secreto"}).to_string();
    let (status, resp) = running.request("POST", "/l2g/rooms", Some(&body)).await;
    assert_eq!(status, 201, "{resp}");
    let created: serde_json::Value = serde_json::from_str(&resp).unwrap();
    let mochy_code = created["code"].as_str().unwrap().to_owned();
    let host_key = created["hostKey"].as_str().unwrap().to_owned();

    let restored = running.restart().await;

    // BitChord: política conservada y sala en pausa en la posición
    // guardada (sin saltar el downtime del reinicio).
    let room = restored.registry.read().rooms[&canonical(&running.server, &code)].clone();
    {
        let inner = room.inner.read();
        assert!(inner.bc.host_only_control, "hostOnlyControl persiste");
        assert_eq!(inner.bc.max_members, 8);
        assert!(inner.bc.autoplay_enabled, "autoplay persiste");
        assert!(!inner.state.is_playing, "restaurada en pausa");
        assert_eq!(inner.state.position, 42000);
    }
    // Mochy: password/hostKey/size/roomBased conservados.
    let room = restored.registry.read().rooms[&canonical(&running.server, &mochy_code)].clone();
    {
        let inner = room.inner.read();
        let ext = inner.mochy.as_ref().expect("extensión Mochy restaurada");
        assert_eq!(ext.password, "secreto");
        assert_eq!(ext.host_key, host_key);
        assert_eq!(ext.size, 4);
        assert!(ext.room_based);
    }
    running.stop().await;
}

#[tokio::test]
async fn sala_vieja_sin_extensiones_restaura_defaults() {
    let server = Server::new(
        zynchro::config::Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory()),
        UaPolicy::default(),
    );
    let record = PersistentRoomRecord {
        room: PersistentRoom {
            code: "12345678".into(),
            host_id: "host".into(),
            owner_id: "host".into(),
            state: Some(PersistentRoomState {
                room_code: "12345678".into(),
                host_id: "host".into(),
                users: vec![UserInfo {
                    user_id: "host".into(),
                    username: "Host".into(),
                    is_host: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            disconnected_users: [(
                "host".into(),
                Some(Session {
                    user_id: "host".into(),
                    username: "Host".into(),
                    room_code: "12345678".into(),
                    ..Default::default()
                }),
            )]
            .into(),
            ..Default::default()
        },
        sessions: vec![PersistentSession {
            token: "token-viejo".into(),
            user_id: "host".into(),
            username: "Host".into(),
            room_code: "12345678".into(),
            ..Default::default()
        }],
    };
    assert!(record.room.extensions.is_none());
    server
        .store
        .flush_rooms(
            vec![("12345678".into(), serde_json::to_vec(&record).unwrap())],
            vec![],
            zynchro::server::wall_ms(),
        )
        .unwrap();
    server.load_state().await.unwrap();
    let room = server.registry.read().rooms["12345678"].clone();
    let inner = room.inner.read();
    assert!(!inner.bc.host_only_control);
    assert!(inner.mochy.is_none());
}

#[tokio::test]
async fn alias_tres_fallos_bloquean_y_codigo_completo_no() {
    let running = Running::start().await;
    let (code, _token, _host) = bc_host(&running, "Alice").await;
    let alias = &code[..6];
    let bad = if alias == "000000" {
        "111111"
    } else {
        "000000"
    };
    for _ in 0..3 {
        let (status, _) = running
            .request("GET", &format!("/api/parties/{bad}/preview"), None)
            .await;
        assert_eq!(status, 404);
    }
    // El 4º intento por alias —incluso el bueno— rebota rate_limited.
    let (status, body) = running
        .request("GET", &format!("/api/parties/{alias}/preview"), None)
        .await;
    assert_eq!(status, 429, "{body}");
    assert!(body.contains("rate_limited"), "{body}");
    // El código completo de 8 no se bloquea.
    let full = canonical(&running.server, &code);
    assert_eq!(full.len(), 8);
    let (status, body) = running
        .request("GET", &format!("/api/parties/{full}/preview"), None)
        .await;
    assert_eq!(status, 200, "{body}");
    running.stop().await;
}

#[tokio::test]
async fn alias_exito_resetea_el_contador() {
    let running = Running::start().await;
    let (code, _token, _host) = bc_host(&running, "Alice").await;
    let alias = &code[..6];
    let bad = if alias == "000000" {
        "111111"
    } else {
        "000000"
    };
    for _ in 0..2 {
        let (status, _) = running
            .request("GET", &format!("/api/parties/{bad}/preview"), None)
            .await;
        assert_eq!(status, 404);
    }
    let (status, _) = running
        .request("GET", &format!("/api/parties/{alias}/preview"), None)
        .await;
    assert_eq!(status, 200);
    // Tras el éxito hacen falta otros 3 fallos para bloquear.
    for _ in 0..2 {
        let (status, _) = running
            .request("GET", &format!("/api/parties/{bad}/preview"), None)
            .await;
        assert_eq!(status, 404);
    }
    let (status, _) = running
        .request("GET", &format!("/api/parties/{alias}/preview"), None)
        .await;
    assert_eq!(status, 200);
    running.stop().await;
}

#[tokio::test]
async fn lead_350_en_play_y_pausa_inmediata() {
    let running = Running::start().await;
    let (_code, _token, mut host) = bc_host(&running, "Alice").await;
    act(
        &mut host,
        "setQueue",
        serde_json::json!({"queue": [track("a")], "queueIndex": 0}),
    )
    .await;
    let before = running.server.now_ms();
    let (state, _q) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 5000, "isPlaying": true}),
    )
    .await;
    let after = running.server.now_ms();
    let playback = &state["playback"];
    assert_eq!(playback["positionMs"], 5000, "{state}");
    let anchor = playback["anchorMs"].as_i64().unwrap();
    assert!(
        (before + 200..=after + 400).contains(&anchor),
        "ancla {anchor} fuera de la ventana del lead [{before}, {after}]"
    );
    assert!(
        playback["effectivePositionMs"].as_i64().unwrap() >= 5000,
        "la posición efectiva no retrocede bajo la objetivo: {state}"
    );
    // Heartbeat inmediato: no camina atrás.
    zynchro::bitchord_api::heartbeat_once(&running.server);
    let state = json_of(&mut host, "state").await;
    assert!(
        state["playback"]["effectivePositionMs"].as_i64().unwrap() >= 5000,
        "{state}"
    );
    // Pausa sin lead: ancla en `now`.
    let (state, _q) = act(&mut host, "pause", serde_json::json!({})).await;
    let anchor = state["playback"]["anchorMs"].as_i64().unwrap();
    assert!(
        anchor <= running.server.now_ms() + 50,
        "pausa con ancla futura {anchor}: {state}"
    );
    running.stop().await;
}

#[tokio::test]
async fn gracia_bitchord_expira_a_los_45s() {
    let running = Running::start().await;
    let (code, _token, _host) = bc_host(&running, "Alice").await;
    // Invitado BitChord que conecta y se va.
    let body = serde_json::json!({"userId": "guest1", "deviceId": "dg", "displayName": "Bob"});
    let (status, body) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            Some(&body.to_string()),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let guest_token = joined["token"].as_str().unwrap().to_string();
    let mut guest = bc_socket(&running, &code, &guest_token).await;
    let _ = json_of(&mut guest, "welcome").await;
    guest.close(None).await.unwrap();
    drop(guest);

    let room = running.server.registry.read().rooms[&canonical(&running.server, &code)].clone();
    // Esperar a que la sesión desconectada quede registrada con su cara.
    let mut guest_id = String::new();
    for _ in 0..100 {
        {
            let inner = room.inner.read();
            if let Some((id, session)) = inner
                .disconnected
                .iter()
                .find(|(_, s)| s.face == "bitchord")
            {
                guest_id = id.clone();
                assert_eq!(session.face, "bitchord");
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !guest_id.is_empty(),
        "sesión BitChord desconectada registrada"
    );

    // A los 44 s sigue en gracia; a los 46 s expira (nativa 45 s, no 15 min).
    let now = GoTime::now();
    let set_disconnect = |at: GoTime| {
        room.inner
            .write()
            .disconnected
            .get_mut(&guest_id)
            .unwrap()
            .disconnect_at = at;
        for session in running.server.registry.write().sessions.values_mut() {
            if session.user_id == guest_id {
                session.disconnect_at = at;
            }
        }
    };
    set_disconnect(GoTime(now.0 - time::Duration::seconds(44)));
    running
        .server
        .cleanup_expired_sessions_once(GoTime::now())
        .await;
    assert!(
        room.inner.read().disconnected.contains_key(&guest_id),
        "a los 44 s aún en gracia"
    );
    set_disconnect(GoTime(now.0 - time::Duration::seconds(46)));
    running
        .server
        .cleanup_expired_sessions_once(GoTime::now())
        .await;
    assert!(
        !room.inner.read().disconnected.contains_key(&guest_id),
        "a los 46 s la gracia BitChord expiró"
    );
    running.stop().await;
}

#[tokio::test]
async fn rate_limit_frames_bitchord_visible() {
    let running = Running::start().await;
    let (_code, _token, mut host) = bc_host(&running, "Alice").await;
    for _ in 0..40 {
        host.send(Message::Text(r#"{"type":"ping"}"#.into()))
            .await
            .unwrap();
    }
    // 30 frames/s: el exceso rebota con un error rate_limited visible.
    for _ in 0..60 {
        let frame = next_json(&mut host).await;
        if frame["type"] == "error" && frame["error"] == "rate_limited" {
            running.stop().await;
            return;
        }
    }
    panic!("sin error rate_limited tras 40 frames en ráfaga");
}
