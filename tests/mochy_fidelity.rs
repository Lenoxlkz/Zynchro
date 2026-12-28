//! Ronda 20 — fidelidad Mochy: play con posición y error visible,
//! barrera con generación sin bloquear el socket, size como cupo,
//! end para todos, state real (rev/speed/waiting/heartbeat), next y
//! cola del núcleo, spectate/pos de verdad, asientos, errores
//! traducidos, burst y hello-timeout.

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
    fn room(&self, alias: &str) -> Arc<zynchro::server::Room> {
        self.server
            .registry
            .read()
            .rooms
            .values()
            .find(|room| room.code.starts_with(alias))
            .cloned()
            .expect("sala viva")
    }
}

async fn send(socket: &mut Socket, frame: serde_json::Value) {
    socket
        .send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
}

async fn next_json(socket: &mut Socket) -> serde_json::Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timeout esperando frame")
            .expect("socket cerrado");
        if let Ok(Message::Text(text)) = message {
            return serde_json::from_str(&text).expect("JSON inválido");
        }
    }
}

async fn json_of(socket: &mut Socket, kind: &str) -> serde_json::Value {
    loop {
        let frame = next_json(socket).await;
        if frame["t"] == kind || frame["type"] == kind {
            return frame;
        }
    }
}

async fn json_until(
    socket: &mut Socket,
    kind: &str,
    pred: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    loop {
        let frame = json_of(socket, kind).await;
        if pred(&frame) {
            return frame;
        }
    }
}

async fn error_of(socket: &mut Socket, code: &str) -> serde_json::Value {
    loop {
        let frame = next_json(socket).await;
        if frame["t"] == "error" && frame["code"] == code {
            return frame;
        }
    }
}

/// Lee hasta `kind` o agota el plazo (descarta el resto).
async fn try_json_of(socket: &mut Socket, kind: &str, wait: Duration) -> Option<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(remaining, socket.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
                if frame["t"] == kind {
                    return Some(frame);
                }
            }
            _ => return None,
        }
    }
}

async fn mochy_socket(running: &Running, code: &str) -> Socket {
    let mut request = format!("ws://{}/l2g/rooms/{code}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("user-agent", "Mochy/test".parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (socket, _) = client_async(request, stream).await.unwrap();
    socket
}

async fn create_mochy(running: &Running, size: i64, room_based: bool) -> (String, String) {
    let body = serde_json::json!({"size": size, "roomBased": room_based}).to_string();
    let (status, resp) = running.request("POST", "/l2g/rooms", Some(&body)).await;
    assert_eq!(status, 201, "{resp}");
    let created: serde_json::Value = serde_json::from_str(&resp).unwrap();
    (
        created["code"].as_str().unwrap().to_owned(),
        created["hostKey"].as_str().unwrap().to_owned(),
    )
}

async fn mochy_host(running: &Running, code: &str, host_key: &str, name: &str) -> Socket {
    let mut socket = mochy_socket(running, code).await;
    send(
        &mut socket,
        serde_json::json!({"t":"hello","v":1,"hostKey":host_key,"name":name}),
    )
    .await;
    let _ = json_of(&mut socket, "welcome").await;
    socket
}

async fn mochy_guest(running: &Running, code: &str, name: &str) -> (Socket, serde_json::Value) {
    let mut socket = mochy_socket(running, code).await;
    send(
        &mut socket,
        serde_json::json!({"t":"hello","v":1,"name":name}),
    )
    .await;
    let welcome = json_of(&mut socket, "welcome").await;
    (socket, welcome)
}

fn track(id: &str) -> serde_json::Value {
    serde_json::json!({
        "yt": id, "title": format!("Song {id}"), "artists": ["Artist"],
        "durationMs": 200_000, "album": "Album",
        "thumb": "https://example.com/t.jpg", "isrc": "USABC1234567",
    })
}

async fn metro_socket(running: &Running) -> Socket {
    let mut request = format!("ws://{}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("user-agent", "Metrolist/test".parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _) = client_async(request, stream).await.unwrap();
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
    let _ = ws_next(&mut socket).await;
    socket
}

async fn ws_next(socket: &mut Socket) -> wire::DecodedRequest {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timeout Metrolist")
            .expect("socket cerrado");
        if let Ok(Message::Binary(data)) = message {
            return wire::decode_request(data).unwrap();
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

#[tokio::test]
async fn play_position_invalid_no_barrier_pause_during_barrier_and_heartbeat() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 4, false).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    let (mut guest, _) = mochy_guest(&running, &code, "Guest").await;

    // Play inválido (yt nulo): error visible, sin load sobre pista vieja.
    send(
        &mut host,
        serde_json::json!({"t":"play","track":{"yt":null,"title":"X"},"positionMs":0}),
    )
    .await;
    let err = error_of(&mut host, "bad_track").await;
    assert_eq!(err["about"], "play");
    assert!(
        try_json_of(&mut guest, "load", Duration::from_millis(300))
            .await
            .is_none(),
        "un play inválido no dispara la barrera"
    );

    // Play válido con posición: load con esa posición; el socket del
    // host sigue vivo durante la barrera (ping→pong) y una pausa en
    // plena barrera la cancela (ready tardío no resucita).
    send(
        &mut host,
        serde_json::json!({"t":"play","track":track("songA"),"positionMs":12_345}),
    )
    .await;
    let load = json_of(&mut guest, "load").await;
    assert_eq!(load["positionMs"], 12_345);
    let load_rev = load["rev"].as_i64().unwrap();
    send(&mut host, serde_json::json!({"t":"ping","t0":42})).await;
    let pong = json_of(&mut host, "pong").await;
    assert_eq!(pong["t0"], 42);
    // Ready de rev vieja: ignorado.
    send(
        &mut guest,
        serde_json::json!({"t":"ready","rev":load_rev - 1}),
    )
    .await;
    assert!(
        try_json_of(&mut guest, "start", Duration::from_millis(300))
            .await
            .is_none()
    );
    // Pausa durante la barrera.
    send(
        &mut host,
        serde_json::json!({"t":"state","playing":false,"positionMs":12_345}),
    )
    .await;
    let state = json_of(&mut guest, "state").await;
    assert_eq!(state["state"]["playing"], false);
    assert_eq!(state["state"]["waiting"], false);
    send(&mut guest, serde_json::json!({"t":"ready","rev":load_rev})).await;
    assert!(
        try_json_of(&mut guest, "start", Duration::from_millis(400))
            .await
            .is_none(),
        "start tardío no resucita la pausa"
    );

    // Play de nuevo: ready correcto → start con la posición pedida.
    send(
        &mut host,
        serde_json::json!({"t":"play","track":track("songA"),"positionMs":12_345}),
    )
    .await;
    let load = json_of(&mut guest, "load").await;
    send(
        &mut guest,
        serde_json::json!({"t":"ready","rev":load["rev"]}),
    )
    .await;
    let start = json_of(&mut guest, "start").await;
    assert_eq!(start["positionMs"], 12_345);
    let state = json_of(&mut guest, "state").await;
    assert_eq!(state["state"]["playing"], true);
    assert_eq!(state["state"]["track"]["isrc"], "USABC1234567");
    let rev = state["state"]["rev"].as_i64().unwrap();

    // Heartbeat del host: ni start ni rev nuevo.
    send(
        &mut host,
        serde_json::json!({"t":"state","playing":true,"positionMs":12_600,"speed":1.0}),
    )
    .await;
    assert!(
        try_json_of(&mut guest, "start", Duration::from_millis(400))
            .await
            .is_none(),
        "el heartbeat no se convierte en start"
    );
    // Speed real: se difunde y queda en el state.
    send(
        &mut host,
        serde_json::json!({"t":"state","playing":true,"positionMs":12_700,"speed":2.0}),
    )
    .await;
    let state = json_of(&mut guest, "state").await;
    assert_eq!(state["state"]["speed"], 2.0);
    assert!(state["state"]["rev"].as_i64().unwrap() > rev);
    // Speed inválida: error visible.
    send(
        &mut host,
        serde_json::json!({"t":"state","playing":true,"positionMs":12_700,"speed":99.0}),
    )
    .await;
    let _ = error_of(&mut host, "bad_speed").await;

    running.stop().await;
}

#[tokio::test]
async fn barrier_disconnect_recalculates_without_waiting_ceiling() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 4, false).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    let (mut guest, _) = mochy_guest(&running, &code, "Guest").await;
    send(
        &mut host,
        serde_json::json!({"t":"play","track":track("songB"),"positionMs":0}),
    )
    .await;
    let _ = json_of(&mut guest, "load").await;
    // El único invitado pendiente se desconecta: start sin esperar 6 s.
    guest.close(None).await.unwrap();
    let start = tokio::time::timeout(Duration::from_secs(3), json_of(&mut host, "start"))
        .await
        .expect("start tras desconexión en barrera");
    assert_eq!(start["positionMs"], 0);
    running.stop().await;
}

#[tokio::test]
async fn size_is_hard_cap_and_settings_applies() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 2, true).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    let (mut guest, _) = mochy_guest(&running, &code, "Guest").await;

    // Tercero Mochy: room_full visible.
    let mut third = mochy_socket(&running, &code).await;
    send(
        &mut third,
        serde_json::json!({"t":"hello","v":1,"name":"Third"}),
    )
    .await;
    let _ = error_of(&mut third, "room_full").await;

    // Tercero Metrolist: también capa (cupo para todos los protocolos).
    let mut metro = metro_socket(&running).await;
    metro
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: format!("{code}00"),
                username: "Metro".into(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let err = ws_type(&mut metro, MSG_TYPE_ERROR).await;
    let payload: pb::ErrorPayload = err.decode_payload().unwrap();
    assert_eq!(payload.code, "room_full");

    // Espectador no consume cupo.
    let mut spec = mochy_socket(&running, &code).await;
    send(
        &mut spec,
        serde_json::json!({"t":"hello","v":1,"spectate":true}),
    )
    .await;
    let _ = json_of(&mut spec, "welcome").await;

    // Settings inválido y válido (difundido a invitados y espectador).
    send(&mut host, serde_json::json!({"t":"settings","size":99})).await;
    let _ = error_of(&mut host, "bad_settings").await;
    send(
        &mut host,
        serde_json::json!({"t":"settings","size":3,"roomBased":true,"hostOnlyControl":true}),
    )
    .await;
    let settings = json_of(&mut guest, "settings").await;
    assert_eq!(settings["size"], 3);
    assert_eq!(settings["hostOnlyControl"], true);
    let _ = json_of(&mut spec, "settings").await;
    let members = json_of(&mut guest, "members").await;
    assert_eq!(members["hostOnlyControl"], true);

    // Con size 3 el tercero ya entra.
    let (_third2, welcome) = mochy_guest(&running, &code, "Third").await;
    assert_eq!(welcome["room"]["size"], 3);

    running.stop().await;
}

#[tokio::test]
async fn end_terminates_for_every_protocol() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 6, false).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    let (mut guest, _) = mochy_guest(&running, &code, "Guest").await;
    let mut spec = mochy_socket(&running, &code).await;
    send(
        &mut spec,
        serde_json::json!({"t":"hello","v":1,"spectate":true}),
    )
    .await;
    let _ = json_of(&mut spec, "welcome").await;
    let mut metro = metro_socket(&running).await;
    metro
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: format!("{code}00"),
                username: "Metro".into(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    let _ = ws_type(&mut metro, MSG_TYPE_JOIN_APPROVED).await;
    // Invitado BitChord en la misma sala.
    let join_body =
        serde_json::json!({"userId":"bc1","deviceId":"d","displayName":"Bc"}).to_string();
    let (status, resp) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            Some(&join_body),
        )
        .await;
    assert_eq!(status, 200, "{resp}");
    let joined: serde_json::Value = serde_json::from_str(&resp).unwrap();
    let token = joined["token"].as_str().unwrap().to_owned();
    let mut bc_request = format!("ws://{}/ws/parties/{code}", running.address)
        .into_client_request()
        .unwrap();
    bc_request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    let (mut bc, _) = client_async(bc_request, stream).await.unwrap();
    let _ = json_of(&mut bc, "welcome").await;

    send(&mut host, serde_json::json!({"t":"end"})).await;
    let bye = json_of(&mut bc, "bye").await;
    assert_eq!(bye["reason"], "ended");
    let bye = json_of(&mut guest, "bye").await;
    assert_eq!(bye["reason"], "ended");
    let bye = json_of(&mut spec, "bye").await;
    assert_eq!(bye["reason"], "ended");
    let kicked = ws_type(&mut metro, MSG_TYPE_KICKED).await;
    let payload: pb::KickedPayload = kicked.decode_payload().unwrap();
    assert_eq!(payload.reason, "ended");
    let (status, _) = running
        .request("GET", &format!("/l2g/rooms/{code}"), None)
        .await;
    assert_eq!(status, 404, "la sala terminó para todos");

    running.stop().await;
}

#[tokio::test]
async fn spectate_pos_seats_members_and_kick() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 4, true).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    let mut spec = mochy_socket(&running, &code).await;
    send(
        &mut spec,
        serde_json::json!({"t":"hello","v":1,"spectate":true}),
    )
    .await;
    let _ = json_of(&mut spec, "welcome").await;

    // Invitado con avatar http (descartado) y handle con @ (saneado).
    let mut guest = mochy_socket(&running, &code).await;
    send(
        &mut guest,
        serde_json::json!({
            "t":"hello","v":1,"name":"Guest",
            "avatar":"http://example.com/a.png","handle":"@guest_1",
        }),
    )
    .await;
    let welcome = json_of(&mut guest, "welcome").await;
    let guest_id = welcome["you"]["memberId"].as_str().unwrap().to_owned();
    // El espectador recibe members al entrar el invitado.
    let members = json_of(&mut spec, "members").await;
    let guest_member = members["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == guest_id)
        .expect("invitado en members del espectador")
        .clone();
    assert!(guest_member.get("avatar").is_none(), "avatar http fuera");
    assert_eq!(guest_member["handle"], "guest_1");

    // Frames del espectador rebotan con error spectator.
    send(
        &mut spec,
        serde_json::json!({"t":"play","track":track("songX"),"positionMs":0}),
    )
    .await;
    let _ = error_of(&mut spec, "spectator").await;

    // Asientos: sentarse, moverse libera el anterior, propio ok,
    // ocupado por otro rebota.
    send(&mut guest, serde_json::json!({"t":"seat","index":0})).await;
    let members = json_until(&mut host, "members", |m| m["seats"][0] == guest_id).await;
    assert_eq!(members["seats"][0], guest_id);
    send(&mut guest, serde_json::json!({"t":"seat","index":1})).await;
    let members = json_until(&mut host, "members", |m| m["seats"][1] == guest_id).await;
    assert!(members["seats"][0].is_null());
    assert_eq!(members["seats"][1], guest_id);
    send(&mut guest, serde_json::json!({"t":"seat","index":1})).await;
    let _ = json_of(&mut host, "members").await;
    send(&mut host, serde_json::json!({"t":"seat","index":1})).await;
    let _ = error_of(&mut host, "seat_taken").await;

    // Pos: relay al resto, validación y rate-limit.
    send(
        &mut guest,
        serde_json::json!({"t":"pos","x":1.5,"z":-2.0,"yaw":0.5}),
    )
    .await;
    let pos = json_of(&mut host, "pos").await;
    assert_eq!(pos["id"], guest_id);
    assert_eq!(pos["x"], 1.5);
    let pos = json_of(&mut spec, "pos").await;
    assert_eq!(pos["z"], -2.0);
    send(
        &mut guest,
        serde_json::json!({"t":"pos","x":9.0,"z":9.0,"yaw":0.0}),
    )
    .await;
    assert!(
        try_json_of(&mut host, "pos", Duration::from_millis(300))
            .await
            .is_none(),
        "pos dentro de 125 ms se descarta"
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    send(&mut guest, serde_json::json!({"t":"pos","x":"no","z":0})).await;
    let _ = error_of(&mut guest, "bad_pos").await;

    // Sugerencia del invitado llega al espectador; play del host le
    // manda load/start.
    send(
        &mut guest,
        serde_json::json!({"t":"suggest","track":track("songS")}),
    )
    .await;
    let suggestions = json_of(&mut spec, "suggestions").await;
    assert_eq!(suggestions["items"][0]["track"]["yt"], "songS");
    assert_eq!(suggestions["items"][0]["track"]["album"], "Album");
    assert_eq!(suggestions["items"][0]["track"]["isrc"], "USABC1234567");

    // Kick: bye al expulsado y asiento limpio en members.
    send(
        &mut host,
        serde_json::json!({"t":"kick","memberId":guest_id}),
    )
    .await;
    let bye = json_of(&mut guest, "bye").await;
    assert_eq!(bye["reason"], "kicked");
    let members = json_until(&mut host, "members", |m| {
        m["members"]
            .as_array()
            .is_some_and(|list| list.iter().all(|u| u["id"] != guest_id))
    })
    .await;
    assert!(members["seats"][1].is_null());
    // Errores del núcleo traducidos: kick/transfer a desconocido.
    send(
        &mut host,
        serde_json::json!({"t":"kick","memberId":"nadie"}),
    )
    .await;
    let _ = error_of(&mut host, "user_not_found").await;
    send(
        &mut host,
        serde_json::json!({"t":"transfer","memberId":"nadie"}),
    )
    .await;
    let _ = error_of(&mut host, "user_not_found").await;

    running.stop().await;
}

#[tokio::test]
async fn next_enters_core_queue_approves_suggestion_and_dedupes() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 4, false).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    let (mut guest, _) = mochy_guest(&running, &code, "Guest").await;

    // Sugerencia → el host la anuncia como next (la encoló local):
    // entra en la cola del núcleo y la sugerencia queda aprobada.
    send(
        &mut guest,
        serde_json::json!({"t":"suggest","track":track("songS")}),
    )
    .await;
    let _ = json_of(&mut host, "suggestions").await;
    send(
        &mut host,
        serde_json::json!({"t":"next","track":track("songS")}),
    )
    .await;
    let next = json_of(&mut guest, "next").await;
    assert_eq!(next["track"]["yt"], "songS");
    let notice = json_of(&mut guest, "suggestion").await;
    assert_eq!(notice["status"], "approved");
    {
        let room = running.room(&code);
        let inner = room.inner.read();
        assert_eq!(inner.state.queue().len(), 1);
        assert_eq!(inner.state.queue()[0].id(), "songS");
        assert!(inner.suggestions.is_empty());
    }
    // Repetir el next no duplica en cola.
    send(
        &mut host,
        serde_json::json!({"t":"next","track":track("songS")}),
    )
    .await;
    let _ = json_of(&mut guest, "next").await;
    assert_eq!(running.room(&code).inner.read().state.queue().len(), 1);

    // Welcome de un recién llegado trae el next precargado.
    let (mut late, welcome) = mochy_guest(&running, &code, "Late").await;
    assert_eq!(welcome["room"]["next"]["yt"], "songS");

    // Play de la anunciada: consume la copia de la cola (sin duplicar).
    send(
        &mut host,
        serde_json::json!({"t":"play","track":track("songS"),"positionMs":0}),
    )
    .await;
    let load = json_of(&mut guest, "load").await;
    let late_load = json_of(&mut late, "load").await;
    send(
        &mut guest,
        serde_json::json!({"t":"ready","rev":load["rev"]}),
    )
    .await;
    send(
        &mut late,
        serde_json::json!({"t":"ready","rev":late_load["rev"]}),
    )
    .await;
    let _ = json_of(&mut guest, "start").await;
    {
        let room = running.room(&code);
        let inner = room.inner.read();
        assert!(inner.state.queue().is_empty());
        assert_eq!(inner.state.current_track().unwrap().id(), "songS");
    }

    // Next inválido: error visible; next null limpia el anuncio.
    send(
        &mut host,
        serde_json::json!({"t":"next","track":{"yt":"","title":"X"}}),
    )
    .await;
    let _ = error_of(&mut host, "bad_track").await;
    send(&mut host, serde_json::json!({"t":"next","track":null})).await;
    let next = json_of(&mut guest, "next").await;
    assert!(next["track"].is_null());

    running.stop().await;
}

#[tokio::test]
async fn burst_limit_and_translated_errors() {
    let running = Running::start().await;
    let (code, host_key) = create_mochy(&running, 4, false).await;
    let mut host = mochy_host(&running, &code, &host_key, "Host").await;
    // Suggest inválido y play de invitado en host-only ya cubiertos;
    // aquí: ráfaga de pings corta con burst_limit visible.
    for i in 0..90 {
        let _ = host
            .send(Message::Text(
                serde_json::json!({"t":"ping","t0":i}).to_string().into(),
            ))
            .await;
    }
    let _ = error_of(&mut host, "burst_limit").await;
    running.stop().await;
}

#[tokio::test]
async fn hello_timeout_closes_mute_socket() {
    let running = Running::start().await;
    let (code, _host_key) = create_mochy(&running, 4, false).await;
    let mut socket = mochy_socket(&running, &code).await;
    let err = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
                    if frame["t"] == "error" {
                        return frame;
                    }
                }
                _ => continue,
            }
        }
    })
    .await
    .expect("hello_timeout en plazo");
    assert_eq!(err["about"], "hello");
    running.stop().await;
}
