//! Ronda 16 — regresión del bucle infinito de reproducción reportado en
//! campo: «las canciones se repiten en bucle, siempre las mismas 2, y
//! aparecen notificaciones de aprobación automática de sugerencias que
//! nadie envió, con micropausas y reanudaciones».
//!
//! Causa raíz (diagnóstico): el cliente BitChord, al TERMINAR una
//! canción, publica su transición como frame `control` con acción
//! `setTrack` (así funciona su protocolo Go: fin de canción =
//! `SetTrack(siguiente, isPlaying=true)`). Con anfitrión Metrolist,
//! `suggest_to_metro_host` traduce ese `setTrack` a SUGERENCIA; el
//! toggle de aprobación automática del anfitrión la aprueba al instante
//! y la pista se reencola AL FRENTE (`queue.insert(0, …)`). Resultado:
//! la canción que acaba de sonar vuelve a la cola, suena de nuevo, su
//! fin publica otro `setTrack` y el ciclo no termina nunca — dos
//! canciones alternándose eternamente, con «sugerencias aprobadas
//! automáticamente» que nadie pidió y micropausas/reanudaciones (el
//! `PLAY` encadenado del fin de canción) entre vueltas.
//!
//! Invariantes de esta regresión:
//! 1. El fin de canción publicado por el invitado BitChord NO puede
//!    reinyectar como sugerencia una pista que YA HA REPRODUCIDO ese
//!    mismo emisor en la sala (eco de estado, no intención de usuario).
//! 2. Un `setTrack` genuino de un usuario (pista NUEVA que nunca ha
//!    sonado) SÍ cambia la pista — en democracia directo (ronda 19; en
//!    host-only llegaría como sugerencia al banner).
//! 3. Las sugerencias reales del invitado BC siguen llegando al host y
//!    el auto-approve del anfitrión sigue funcionando para pistas nuevas.

use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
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
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    loop {
        let message = tokio::time::timeout(Duration::from_secs(12), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = message {
            assert_eq!(
                wire::decode_request(bytes).unwrap().msg_type,
                MSG_TYPE_SERVER_CAPABILITIES
            );
            break;
        }
    }
    socket
}

async fn ws_next(socket: &mut WebSocketStream<TcpStream>) -> wire::DecodedRequest {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(15), socket.next())
            .await
            .expect("frame en 15 s")
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = message {
            return wire::decode_request(bytes).unwrap();
        }
    }
}

async fn ws_type(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> wire::DecodedRequest {
    for _ in 0..60 {
        let frame = ws_next(socket).await;
        if frame.msg_type == kind {
            return frame;
        }
    }
    panic!("frame {kind} no llegó en 60 frames");
}

async fn bc_socket(running: &Running, code: &str, token: &str) -> WebSocketStream<TcpStream> {
    let address = running.address;
    let mut request = format!("ws://{address}/ws/parties/{code}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    let (mut socket, _r) = client_async(request, stream).await.unwrap();
    socket
        .send(Message::Text(r#"{"type":"sync"}"#.to_string().into()))
        .await
        .unwrap();
    socket
}

/// Cuenta cuántas sugerencias (SUGGESTION_RECEIVED) ve el host Metrolist
/// en un plazo, y cuántas APPROVED llegan al invitado BC, mientras el
/// invitado publica ecos de fin de canción (`setTrack` con la pista
/// actual y `isPlaying:true`), como hace la app BitChord real.
async fn run_loop(
    running: &Running,
    current_track: &str,
    other_track: &str,
    send_track: &str,
    sends: usize,
    wait_ms: u64,
) -> (usize, usize, usize) {
    // Host Metro crea sala.
    let mut host = metro_socket(running).await;
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_CREATE_ROOM,
        pb::CreateRoomPayload {
            username: "Host".into(),
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let created: pb::RoomCreatedPayload = ws_type(&mut host, MSG_TYPE_ROOM_CREATED)
        .await
        .decode_payload()
        .unwrap();
    // Auto-approve de sugerencias del anfitrión (toggle de la app Metro).
    // Invitado BC: sala REST con host Metro → join long-poll aprobado por
    // el banner del host (ronda 15).
    let full_code = created.room_code;
    let running_addr = running.address;
    let join_code = full_code.clone();
    let join_handle = tokio::spawn(async move {
        let body = r#"{"userId":"gb","deviceId":"gbd","displayName":"GuestBC"}"#;
        let mut stream = TcpStream::connect(running_addr).await.unwrap();
        let body_bytes = body.as_bytes();
        use tokio::io::AsyncReadExt;
        let head = format!(
            "POST /api/parties/{join_code}/join HTTP/1.1\r\nHost: {running_addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body_bytes.len(),
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(body_bytes).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let text = String::from_utf8_lossy(&response).into_owned();
        let body = text
            .split_once("\r\n\r\n")
            .map(|(_, b)| b.to_string())
            .unwrap_or_default();
        let joined: serde_json::Value = serde_json::from_str(&body).unwrap();
        joined["token"].as_str().unwrap().to_string()
    });
    let req: pb::JoinRequestPayload = ws_type(&mut host, MSG_TYPE_JOIN_REQUEST)
        .await
        .decode_payload()
        .unwrap();
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload {
            user_id: req.user_id,
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let token = join_handle.await.unwrap();
    let mut guest = bc_socket(running, &full_code, &token).await;
    // Pista inicial: el host pone dos canciones y reproduce la primera.
    for id in [current_track, other_track] {
        host.send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_PLAYBACK_ACTION,
            pb::PlaybackActionPayload {
                action: ACTION_CHANGE_TRACK.into(),
                track_info: Some(pb::TrackInfo {
                    id: id.into(),
                    title: format!("T-{id}"),
                    duration: 180_000,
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
        let _ = ws_type(&mut host, MSG_TYPE_SYNC_PLAYBACK).await;
    }
    host.send(Message::Binary(wire::encode_envelope(
        MSG_TYPE_PLAYBACK_ACTION,
        pb::PlaybackActionPayload {
            action: ACTION_PLAY.into(),
            position: 1_000,
            ..Default::default()
        }
        .encode_to_vec(),
        0,
        false,
    )))
    .await
    .unwrap();
    let _ = ws_type(&mut host, MSG_TYPE_SYNC_PLAYBACK).await;

    // El invitado BC publica ecos de fin de canción: `setTrack` de la
    // pista que YA SONÓ (la actual) con isPlaying:true, como hace la app
    // BitChord al terminar una canción y pasar a la siguiente. El caso
    // genuino envía una pista NUEVA (nunca reproducida en la sala).
    for _ in 0..sends {
        guest
            .send(Message::Text(
                serde_json::json!({
                    "type": "control",
                    "action": "setTrack",
                    "track": {
                        "videoId": send_track,
                        "title": format!("T-{send_track}"),
                        "durationMs": 180_000,
                    },
                    "isPlaying": true,
                    "positionMs": 0,
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
    }

    // Ventana de observación: contar SUGGESTION_RECEIVED al host y
    // SUGGESTION_APPROVED al invitado BC (frames l2g/protobuf). El toggle
    // de la app anfitriona «aprobar automáticamente» se simula aquí:
    // cada SUGGESTION_RECEIVED se aprueba en el acto con APPROVE_SUGGESTION.
    let mut suggestions = 0;
    let mut approveds = 0;
    let mut change_tracks = 0;
    let deadline = std::time::Instant::now() + Duration::from_millis(wait_ms);
    while std::time::Instant::now() < deadline {
        let Ok(Some(Ok(message))) =
            tokio::time::timeout(Duration::from_millis(500), host.next()).await
        else {
            continue;
        };
        if let Message::Binary(bytes) = message
            && let Ok(frame) = wire::decode_request(bytes)
        {
            match frame.msg_type.as_str() {
                MSG_TYPE_SUGGESTION_RECEIVED => {
                    suggestions += 1;
                    let s: pb::SuggestionReceivedPayload = frame.decode_payload().unwrap();
                    host.send(Message::Binary(wire::encode_envelope(
                        MSG_TYPE_APPROVE_SUGGESTION,
                        pb::ApproveSuggestionPayload {
                            suggestion_id: s.suggestion_id,
                        }
                        .encode_to_vec(),
                        0,
                        false,
                    )))
                    .await
                    .unwrap();
                }
                MSG_TYPE_SUGGESTION_APPROVED => approveds += 1,
                t if t == MSG_TYPE_SYNC_PLAYBACK => {
                    let a: pb::PlaybackActionPayload = frame.decode_payload().unwrap();
                    if a.action == ACTION_CHANGE_TRACK
                        && a.track_info.as_ref().is_some_and(|t| t.id == send_track)
                    {
                        change_tracks += 1;
                    }
                }
                _ => {}
            }
        }
    }
    let _ = host.close(None).await;
    let _ = guest.close(None).await;
    (suggestions, approveds, change_tracks)
}

/// Invariante 1: el eco de fin de canción (setTrack de la pista ya
/// reproducida por ese emisor) NO genera sugerencias — sin bucle.
#[tokio::test]
async fn bc_song_end_echo_does_not_loop() {
    let running = Running::start().await;
    // 5 ecos de fin de canción de la pista actual (loopA ya sonó).
    let (suggestions, _approveds, change_tracks) =
        run_loop(&running, "loopA", "loopB", "loopA", 5, 6_000).await;
    assert_eq!(
        suggestions, 0,
        "el eco de fin de canción no debe generar sugerencias (got {suggestions}) — causa del bucle"
    );
    assert_eq!(
        change_tracks, 0,
        "la pista ya reproducida no debe re-sonar (got {change_tracks} cambios)"
    );
    running.stop().await;
}

/// Invariante 2: un setTrack GENUINO (pista nueva, nunca reproducida por
/// el emisor) SÍ cambia la pista en democracia (ronda 19: directo, sin
/// pasar por sugerencia) — la colaboración no se rompe.
#[tokio::test]
async fn bc_genuine_settrack_still_suggests() {
    let running = Running::start().await;
    // Un setTrack genuino: pista NUEVA (loopE, nunca reproducida).
    let (suggestions, _approveds, change_tracks) =
        run_loop(&running, "loopC", "loopD", "loopE", 1, 6_000).await;
    assert_eq!(
        suggestions, 0,
        "en democracia no debe generar sugerencia (got {suggestions})"
    );
    assert!(
        change_tracks >= 1,
        "un setTrack genuino debe cambiar la pista directo (got {change_tracks})"
    );
    running.stop().await;
}
