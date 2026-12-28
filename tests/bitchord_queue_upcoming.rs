//! Ronda 18: cola BitChord upcoming coherente.
//!
//! El núcleo guarda solo upcoming; a BitChord se le comunica
//! `items=[actual, …upcoming]` con `index=0` (sin actual: upcoming con
//! `index=-1`), que es lo que su cliente lee como «lo que viene tras el
//! índice» (`PartyQueueReading.kt` / `PartySync.reconcileQueue`).
//! Regresiones: setTrack no borra la cola (el cliente manda setQueue
//! previo solo si difiere y setTrack sin queue), setQueue con historial
//! se traduce a upcoming, duplicados manuales y fromAutoplay según el Go,
//! remove/clear/move solo upcoming, hostOnlyControl sin bypass y
//! anfitrión Mochy sin ruta de sugerencia.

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

async fn bc_host(running: &Running, name: &str) -> (String, Socket) {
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
    (code, socket)
}

async fn bc_guest(running: &Running, code: &str, name: &str) -> Socket {
    let body = serde_json::json!({
        "userId": format!("guest-{name}"), "deviceId": "dg", "displayName": name
    });
    let (status, body) = running
        .request(
            "POST",
            &format!("/api/parties/{code}/join"),
            Some(&body.to_string()),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
    let token = joined["token"].as_str().unwrap().to_string();
    let mut socket = bc_socket(running, code, &token).await;
    let _ = json_of(&mut socket, "welcome").await;
    socket
}

fn track(id: &str) -> serde_json::Value {
    serde_json::json!({"videoId": id, "title": format!("Song {id}"), "durationMs": 200000})
}

fn track_auto(id: &str) -> serde_json::Value {
    serde_json::json!({
        "videoId": id, "title": format!("Song {id}"), "durationMs": 200000,
        "fromAutoplay": true
    })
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

/// Envía un control y lee hasta su `activity` (barrera: todos los
/// state/queue del control llegan antes), devolviendo el último state y
/// el último queue vistos.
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

/// Envía un control que debe rebotar y devuelve el frame error.
async fn act_err(socket: &mut Socket, action: &str, extra: serde_json::Value) -> serde_json::Value {
    socket
        .send(Message::Text(control(action, extra).into()))
        .await
        .unwrap();
    json_of(socket, "error").await
}

fn queue_ids(queue: &serde_json::Value) -> Vec<String> {
    queue["queue"]["items"]
        .as_array()
        .unwrap_or_else(|| panic!("sin items: {queue}"))
        .iter()
        .map(|t| t["videoId"].as_str().unwrap().to_string())
        .collect()
}

async fn sync_queue(socket: &mut Socket) -> serde_json::Value {
    socket
        .send(Message::Text(r#"{"type":"syncQueue"}"#.into()))
        .await
        .unwrap();
    json_of(socket, "queue").await
}

#[tokio::test]
async fn set_queue_then_set_track_preserves_upcoming_and_contract() {
    let running = Running::start().await;
    let (_code, mut host) = bc_host(&running, "Alice").await;

    // Como PartySync.publish: setQueue (historial+actual+upcoming) antes
    // que setTrack, y setTrack sin queue.
    let (_s, queue) = act(
        &mut host,
        "setQueue",
        serde_json::json!({"queue": [track("a"), track("b"), track("c")], "queueIndex": 0}),
    )
    .await;
    // Sin pista actual todavía: upcoming con índice -1.
    assert_eq!(queue_ids(&queue), ["b", "c"], "{queue}");
    assert_eq!(queue["queue"]["index"], -1);

    let (state, queue) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    // Contrato: [actual, …upcoming], índice 0, longitudes y seq coherentes.
    assert_eq!(queue_ids(&queue), ["a", "b", "c"], "{queue}");
    assert_eq!(queue["queue"]["index"], 0);
    assert_eq!(state["playback"]["queueIndex"], 0, "{state}");
    assert_eq!(state["playback"]["queueLength"], 3, "{state}");
    assert_eq!(
        state["playback"]["queueSeq"], queue["queue"]["seq"],
        "{state} vs {queue}"
    );
    let seq_with_queue = queue["queue"]["seq"].as_i64().unwrap();

    // Play/pause no mueven queueSeq (solo cambia con la cola comunicada).
    let (state, _q) = act(&mut host, "pause", serde_json::json!({"positionMs": 1000})).await;
    assert_eq!(state["playback"]["queueSeq"], seq_with_queue, "{state}");

    // Avance de fin de canción: setTrack de la cabeza upcoming sin queue
    // no borra el resto.
    let (_s, queue) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("b"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["b", "c"], "{queue}");
    assert!(queue["queue"]["seq"].as_i64().unwrap() > seq_with_queue);

    // setTrack de una pista que no estaba en cola tampoco la borra.
    let (_s, queue) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("d"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["d", "c"], "{queue}");

    host.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn set_queue_history_anchor_empty_and_duplicate_current() {
    let running = Running::start().await;
    let (_code, mut host) = bc_host(&running, "Alice").await;
    act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 0, "isPlaying": true}),
    )
    .await;

    // Historial con la actual repetida: el ancla es el índice del emisor,
    // no la primera copia; la copia futura de «a» se conserva.
    let (_s, queue) = act(
        &mut host,
        "setQueue",
        serde_json::json!({
            "queue": [track("x"), track("a"), track("b"), track("a"), track("c")],
            "queueIndex": 1
        }),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a", "b", "a", "c"], "{queue}");

    // Reiniciar la actual no consume su copia upcoming.
    let (_s, queue) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a", "b", "a", "c"], "{queue}");

    // setQueue vacío aceptado: upcoming vacía, la actual sigue comunicada.
    let (state, queue) = act(
        &mut host,
        "setQueue",
        serde_json::json!({"queue": [], "queueIndex": -1}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a"], "{queue}");
    assert_eq!(state["playback"]["queueIndex"], 0, "{state}");
    assert_eq!(state["playback"]["queueLength"], 1, "{state}");

    host.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn defaults_playing_and_positions_like_go() {
    let running = Running::start().await;
    let (_code, mut host) = bc_host(&running, "Alice").await;
    act(
        &mut host,
        "setQueue",
        serde_json::json!({"queue": [track("a"), track("b")], "queueIndex": 0}),
    )
    .await;

    // setTrack pausado con positionMs conserva la posición.
    let (state, _q) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 5000, "isPlaying": false}),
    )
    .await;
    assert_eq!(state["playback"]["isPlaying"], false, "{state}");
    let pos = state["playback"]["effectivePositionMs"].as_i64().unwrap();
    assert!((5000..6000).contains(&pos), "{state}");

    // play sin positionMs: posición actual, no 0.
    let (state, _q) = act(&mut host, "play", serde_json::json!({})).await;
    assert_eq!(state["playback"]["isPlaying"], true, "{state}");
    let pos = state["playback"]["effectivePositionMs"].as_i64().unwrap();
    assert!(pos >= 5000, "{state}");

    // pause sin positionMs: tampoco reinicia.
    let (state, _q) = act(&mut host, "pause", serde_json::json!({})).await;
    assert_eq!(state["playback"]["isPlaying"], false, "{state}");
    let pos = state["playback"]["effectivePositionMs"].as_i64().unwrap();
    assert!(pos >= 5000, "{state}");

    // next sin opcionales: sonando como el Step del Go.
    let (state, queue) = act(&mut host, "next", serde_json::json!({})).await;
    assert_eq!(state["playback"]["track"]["videoId"], "b", "{state}");
    assert_eq!(state["playback"]["isPlaying"], true, "{state}");
    assert_eq!(queue_ids(&queue), ["b"], "{queue}");

    // previous sin historial: error visible, no silencio.
    let error = act_err(&mut host, "previous", serde_json::json!({})).await;
    assert_eq!(error["error"], "start_of_queue", "{error}");

    // setTrack sin opcionales: sonando desde 0.
    let (state, _q) = act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("c")}),
    )
    .await;
    assert_eq!(state["playback"]["track"]["videoId"], "c", "{state}");
    assert_eq!(state["playback"]["isPlaying"], true, "{state}");

    host.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn queue_add_order_duplicates_and_autoplay_filter() {
    let running = Running::start().await;
    let (_code, mut host) = bc_host(&running, "Alice").await;
    act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 0, "isPlaying": true}),
    )
    .await;

    // Lote en orden, duplicados manuales permitidos.
    let (_s, queue) = act(
        &mut host,
        "queueAdd",
        serde_json::json!({"tracks": [track("x"), track("y"), track("x")]}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a", "x", "y", "x"], "{queue}");

    // playNext: el lote al frente, en orden (no invertido).
    let (_s, queue) = act(
        &mut host,
        "queueAdd",
        serde_json::json!({"tracks": [track("p"), track("q")], "playNext": true}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a", "p", "q", "x", "y", "x"], "{queue}");

    // fromAutoplay: duplicado ya esperando y repetido en el lote se
    // filtran; el manual entra; el nivel viaja de vuelta.
    let (_s, queue) = act(
        &mut host,
        "queueAdd",
        serde_json::json!({"tracks": [
            track_auto("x"), track_auto("z"), track_auto("z"), track("w")
        ]}),
    )
    .await;
    assert_eq!(
        queue_ids(&queue),
        ["a", "p", "q", "x", "y", "x", "z", "w"],
        "{queue}"
    );
    let items = queue["queue"]["items"].as_array().unwrap();
    let z = items.iter().find(|t| t["videoId"] == "z").unwrap();
    let w = items.iter().find(|t| t["videoId"] == "w").unwrap();
    assert_eq!(z["fromAutoplay"], true, "{queue}");
    assert_eq!(w["fromAutoplay"], false, "{queue}");

    // Duplicado manual de la actual: permitido.
    let (_s, queue) = act(
        &mut host,
        "queueAdd",
        serde_json::json!({"track": track("a")}),
    )
    .await;
    assert_eq!(queue_ids(&queue).last().map(String::as_str), Some("a"));

    host.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn remove_clear_move_only_upcoming() {
    let running = Running::start().await;
    let (_code, mut host) = bc_host(&running, "Alice").await;
    act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    act(
        &mut host,
        "queueAdd",
        serde_json::json!({"tracks": [track("b"), track("c"), track("b"), track("d")]}),
    )
    .await;

    // Por videoId: una copia, la primera upcoming.
    let (_s, queue) = act(
        &mut host,
        "queueRemove",
        serde_json::json!({"videoId": "b"}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a", "c", "b", "d"], "{queue}");

    // Por índice comunicado: esa copia concreta (índice 2 = la «b»).
    let (_s, queue) = act(&mut host, "queueRemove", serde_json::json!({"index": 2})).await;
    assert_eq!(queue_ids(&queue), ["a", "c", "d"], "{queue}");

    // La actual no se quita: error visible y cola intacta.
    let error = act_err(
        &mut host,
        "queueRemove",
        serde_json::json!({"videoId": "a"}),
    )
    .await;
    assert_eq!(error["error"], "not_found", "{error}");
    let queue = sync_queue(&mut host).await;
    assert_eq!(queue_ids(&queue), ["a", "c", "d"], "{queue}");

    // Move válido sobre upcoming (índices comunicados 3 -> 1).
    let (_s, queue) = act(
        &mut host,
        "queueMove",
        serde_json::json!({"fromIndex": 3, "toIndex": 1, "videoId": "d"}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["a", "d", "c"], "{queue}");

    // Move tocando la actual o fuera de rango: invalid_move.
    let error = act_err(
        &mut host,
        "queueMove",
        serde_json::json!({"fromIndex": 0, "toIndex": 1}),
    )
    .await;
    assert_eq!(error["error"], "invalid_move", "{error}");
    let error = act_err(
        &mut host,
        "queueMove",
        serde_json::json!({"fromIndex": 1, "toIndex": 9}),
    )
    .await;
    assert_eq!(error["error"], "invalid_move", "{error}");

    // Clear: fuera upcoming, la actual sigue sonando.
    let (state, queue) = act(&mut host, "queueClear", serde_json::json!({})).await;
    assert_eq!(queue_ids(&queue), ["a"], "{queue}");
    assert_eq!(state["playback"]["track"]["videoId"], "a", "{state}");

    host.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn host_only_blocks_move_autoplay_and_queue_add() {
    let running = Running::start().await;
    let (code, mut host) = bc_host(&running, "Alice").await;
    act(
        &mut host,
        "setTrack",
        serde_json::json!({"track": track("a"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    act(
        &mut host,
        "queueAdd",
        serde_json::json!({"tracks": [track("b"), track("c")]}),
    )
    .await;
    host.send(Message::Text(
        control("setHostOnlyControl", serde_json::json!({"enabled": true})).into(),
    ))
    .await
    .unwrap();
    let _ = json_of(&mut host, "members").await;

    let mut guest = bc_guest(&running, &code, "Bob").await;
    for (action, extra) in [
        (
            "queueMove",
            serde_json::json!({"fromIndex": 2, "toIndex": 1, "videoId": "c"}),
        ),
        ("setAutoplay", serde_json::json!({"enabled": true})),
        ("queueAdd", serde_json::json!({"track": track("z")})),
        (
            "setTrack",
            serde_json::json!({"track": track("z"), "positionMs": 0, "isPlaying": true}),
        ),
    ] {
        let error = act_err(&mut guest, action, extra).await;
        assert_eq!(error["error"], "host_only", "{action}: {error}");
    }
    // Nada se aplicó.
    let queue = sync_queue(&mut guest).await;
    assert_eq!(queue_ids(&queue), ["a", "b", "c"], "{queue}");

    guest.close(None).await.unwrap();
    host.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn mochy_host_bc_guest_enqueues_directly() {
    let running = Running::start().await;
    // Sala Mochy con anfitrión l2g.
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            Some(r#"{"size":4,"roomBased":false,"name":"HosMo"}"#),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();
    let request = format!("ws://{}/l2g/rooms/{}/ws", running.address, code)
        .into_client_request()
        .unwrap();
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut mochy, _resp) = client_async(request, stream).await.unwrap();
    mochy
        .send(Message::Text(
            serde_json::json!({"t": "hello", "v": 1, "hostKey": host_key, "name": "HosMo"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = json_of(&mut mochy, "welcome").await;

    // Invitado BitChord: queueAdd y setTrack entran directos (MayControl),
    // no como sugerencia a un supuesto anfitrión Metrolist.
    let mut guest = bc_guest(&running, &code, "GueBC").await;
    let (_s, queue) = act(
        &mut guest,
        "queueAdd",
        serde_json::json!({"track": track("x")}),
    )
    .await;
    assert_eq!(queue_ids(&queue), ["x"], "{queue}");
    let (state, queue) = act(
        &mut guest,
        "setTrack",
        serde_json::json!({"track": track("y"), "positionMs": 0, "isPlaying": true}),
    )
    .await;
    assert_eq!(state["playback"]["track"]["videoId"], "y", "{state}");
    assert_eq!(queue_ids(&queue), ["y", "x"], "{queue}");

    guest.close(None).await.unwrap();
    mochy.close(None).await.unwrap();
    running.stop().await;
}
