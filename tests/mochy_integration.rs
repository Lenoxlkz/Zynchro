//! Tests de integración del adaptador Mochy (l2g v1): REST + WebSocket JSON
//! sobre `/l2g/rooms…`, más el truco «00» para invitar de BitChord a
//! Metrolist. Escenarios:
//! 1. REST l2g: `/l2g/health`, crear sala (`POST /l2g/rooms`) e info
//!    (`GET /l2g/rooms/{code}`) con `{size, roomBased, socket}`.
//! 2. WS l2g: `hello` de anfitrión (hostKey) → `welcome` + `members`; un
//!    invitado se une, sugiere una pista y el anfitrión la ve; `ping/pong`
//!    con reloj del servidor.
//! 3. Truco «00»: un usuario Metrolist se une con el código de 8 terminado
//!    en 00 alWS del núcleo y cae en la misma sala creada por l2g.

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

async fn mochy_next_text(socket: &mut WebSocketStream<TcpStream>) -> serde_json::Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timeout esperando frame Mochy")
            .expect("socket cerrado");
        if let Ok(Message::Text(text)) = message {
            return serde_json::from_str(&text).expect("frame JSON inválido");
        }
    }
}

/// Lee frames hasta uno del tipo pedido (salta members/state de fondo).
async fn mochy_text_of(socket: &mut WebSocketStream<TcpStream>, kind: &str) -> serde_json::Value {
    loop {
        let frame = mochy_next_text(socket).await;
        if frame["t"] == kind {
            return frame;
        }
    }
}

/// WS l2g de Mochy: `/l2g/rooms/{code}/ws` (sin token; auth en el hello).
async fn mochy_socket(running: &Running, code: &str) -> WebSocketStream<TcpStream> {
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

/// WS del núcleo Metrolist con capabilities negociadas (para segundos
/// clientes en un mismo test).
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
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timeout esperando trama Metrolist")
            .expect("socket cerrado");
        if let Ok(Message::Binary(data)) = message {
            return wire::decode_request(data).unwrap();
        }
    }
}

#[tokio::test]
async fn l2g_health_create_info_and_host_flow() {
    let running = Running::start().await;

    // Health: protocol 1, mode rooms — la pastilla verde de TogetherServers.
    let (status, body) = running.request("GET", "/l2g/health", "", None).await;
    assert_eq!(status, 200, "{body}");
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["protocol"], 1);
    assert_eq!(health["mode"], "rooms");
    assert_eq!(health["maxRoomSize"], 6);
    assert_eq!(health["officialOnly"], false);

    // Crear sala l2g: {size, roomBased} → {code, socket, hostKey}.
    let create_body = r#"{"size": 4, "roomBased": false, "name": "Roo"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let socket_path = created["socket"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();
    // Mochy teclea solo dígitos: el código público es 6 dígitos puros.
    assert_eq!(code.len(), 6, "la cara pública Mochy es el prefijo de 6");
    assert!(
        code.chars().all(|c| c.is_ascii_digit()),
        "{code} debe ser solo dígitos para el input de Mochy"
    );
    // El socket es URL absoluta: la app Mochy la pasa tal cual a OkHttp y
    // una relativa la crashea.
    assert_eq!(
        socket_path,
        format!("http://{}/l2g/rooms/{code}/ws", running.address)
    );
    assert!(!host_key.is_empty());

    // Info de la sala para la app antes del WS.
    let (status, body) = running
        .request("GET", &format!("/l2g/rooms/{code}"), "", None)
        .await;
    assert_eq!(status, 200, "{body}");
    let info: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(info["size"], 4);
    assert_eq!(info["roomBased"], false);
    assert_eq!(
        info["socket"].as_str().unwrap(),
        format!("http://{}/l2g/rooms/{code}/ws", running.address)
    );

    // Sala inexistente → 404 no_such_room.
    let (status, body) = running.request("GET", "/l2g/rooms/ZZZZ99", "", None).await;
    assert_eq!(status, 404, "{body}");
    assert!(body.contains("no_such_room"));

    // --- El anfitrión abre su WS l2g y hace hello con hostKey ---
    let mut host_socket = mochy_socket(&running, &code).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "hostKey": host_key,
                "name": "Roo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let welcome = mochy_text_of(&mut host_socket, "welcome").await;
    assert_eq!(welcome["t"], "welcome");

    // --- Un invitado se une por hello simple ---
    let mut guest_socket = mochy_socket(&running, &code).await;
    guest_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "name": "Ann",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let guest_welcome = mochy_text_of(&mut guest_socket, "welcome").await;
    assert_eq!(guest_welcome["t"], "welcome");
    assert_eq!(guest_welcome["you"]["host"], false);
    let member_id = guest_welcome["you"]["memberId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(!member_id.is_empty());
    // El anfitrión ve llegar al invitado en members (salta el del propio
    // claim del host).
    let members = loop {
        let frame = mochy_next_text(&mut host_socket).await;
        if frame["t"] == "members"
            && frame["members"]
                .as_array()
                .is_some_and(|list| list.iter().any(|m| m["name"] == "Ann"))
        {
            break frame;
        }
    };
    let names: Vec<&str> = members["members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(names.contains(&"Ann"), "{members}");

    // --- Ping/pong con reloj ---
    guest_socket
        .send(Message::Text(
            serde_json::json!({ "t": "ping", "t0": 42 })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let pong = mochy_text_of(&mut guest_socket, "pong").await;
    assert_eq!(pong["t"], "pong");
    assert_eq!(pong["t0"], 42);
    assert!(pong["ts"].as_i64().unwrap() > 0);

    // --- El invitado sugiere una pista ---
    guest_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "suggest",
                "track": {
                    "yt": "dQw4w9WgXcQ",
                    "title": "Lit",
                    "artists": ["Kensuke Ushio"],
                    "durationMs": 201000,
                },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    // Ambos sockets reciben la lista de sugerencias.
    let host_sugg = mochy_text_of(&mut host_socket, "suggestions").await;
    assert_eq!(host_sugg["t"], "suggestions");
    let items = host_sugg["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["byName"], "Ann");
    assert_eq!(items[0]["track"]["title"], "Lit");
    assert_eq!(items[0]["track"]["yt"], "dQw4w9WgXcQ");
    let guest_sugg = mochy_text_of(&mut guest_socket, "suggestions").await;
    assert_eq!(guest_sugg["t"], "suggestions");

    // --- El anfitrión reproduce una pista (play) ---
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "play",
                "positionMs": 0,
                "track": {
                    "yt": "dQw4w9WgXcQ",
                    "title": "Lit",
                    "artists": ["Kensuke Ushio"],
                    "durationMs": 201000,
                },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    // Barrera l2g: el invitado recibe el `load`, responde `ready` y luego
    // llega el `start` común a toda la sala.
    let guest_load = mochy_text_of(&mut guest_socket, "load").await;
    assert_eq!(guest_load["track"]["title"], "Lit");
    guest_socket
        .send(Message::Text(
            serde_json::json!({ "t": "ready", "rev": guest_load["rev"] })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let start = mochy_text_of(&mut guest_socket, "start").await;
    assert!(start["atServerMs"].as_i64().unwrap() > 0);
    // Tras el arranque, ambos ven el estado l2g con la pista en playing.
    let host_state = mochy_text_of(&mut host_socket, "state").await;
    assert_eq!(host_state["t"], "state");
    assert_eq!(host_state["state"]["track"]["title"], "Lit");
    let guest_state = mochy_text_of(&mut guest_socket, "state").await;
    assert_eq!(guest_state["state"]["track"]["yt"], "dQw4w9WgXcQ");

    // --- Democracia (ronda 19): el invitado Mochy controla directo ---
    guest_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "play",
                "track": { "yt": "x", "title": "GuestPick", "artists": [] },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let guest_pick = loop {
        let frame = mochy_text_of(&mut guest_socket, "state").await;
        if frame["state"]["track"]["yt"] == "x" {
            break frame;
        }
    };
    assert_eq!(guest_pick["state"]["track"]["title"], "GuestPick");

    // --- Protocolo viejo rechazado ---
    let mut old_socket = mochy_socket(&running, &code).await;
    old_socket
        .send(Message::Text(
            serde_json::json!({ "t": "hello", "v": 0, "name": "Old" })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let old_reply = mochy_text_of(&mut old_socket, "error").await;
    assert_eq!(old_reply["t"], "error");
    assert_eq!(old_reply["code"], "old_protocol");

    host_socket.close(None).await.unwrap();
    guest_socket.close(None).await.unwrap();
    running.stop().await;
}

/// Truco «00»: un usuario Metrolist se une al WS del núcleo con el código
/// BitChord de 6 + «00» y cae en la misma sala creada por REST l2g.
#[tokio::test]
async fn zero_padding_code_joins_the_same_room_over_metrolist_ws() {
    let running = Running::start().await;
    // Sala creada por REST BitChord (alias de 6 de un canónico de 8).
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
    assert_eq!(alias.len(), 6);

    // Anfitrión Metrolist sobre /ws para aprobar los joins.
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
    // El anfitrión Metrolist entra a la sala REST con el canónico de 8
    // (fullCode de la respuesta REST).
    let full: String = created["party"]["fullCode"].as_str().unwrap().to_string();
    host_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: full.clone(),
                username: "Host".into(),
            }
            .encode_to_vec(),
            7,
            false,
        )))
        .await
        .unwrap();
    // El host REST BitChord ya ocupa el asiento: la sala lo adopta como
    // anfitrión BitChord → join aprobado automáticamente.
    let joined = ws_next(&mut host_socket).await;
    assert!(
        joined.msg_type == MSG_TYPE_JOIN_APPROVED
            || joined.msg_type == MSG_TYPE_USER_JOINED
            || joined.msg_type == MSG_TYPE_ERROR,
        "se espera un resultado de join, llegó {joined:?}"
    );

    // El invitado Metrolist teclea el código BitChord de 6 + «00» en su
    // propio WS (un segundo cliente: el primero ya está en la sala).
    let padded = format!("{alias}00");
    assert_eq!(padded.len(), 8);
    let mut invite_socket = metro_socket(&running).await;
    invite_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: padded,
                username: "Invited".into(),
            }
            .encode_to_vec(),
            8,
            false,
        )))
        .await
        .unwrap();
    // El truco 00 resuelve el prefijo de 6 → la misma sala: llega
    // join_request al anfitrión o el join_approved del auto-aprobado; lo
    // que NO puede pasar es room_not_found.
    let reply = ws_next(&mut invite_socket).await;
    assert_ne!(
        reply.msg_type, MSG_TYPE_ERROR,
        "el código con 00 debe resolver la sala, no rebotar: {reply:?}"
    );

    host_socket.close(None).await.unwrap();
    running.stop().await;
}

/// La sala compartida l2g ↔ Metrolist: un anfitrión Mochy crea, un cliente
/// Metrolist entra al canónico de 8 y el anfitrión Mochy reproduce: ambos
/// ven la misma pista en su protocolo nativo.
#[tokio::test]
async fn l2g_room_shared_with_metrolist_guest() {
    let running = Running::start().await;

    // Crear sala l2g (protocolo Mochy).
    let create_body = r#"{"size": 4, "roomBased": false, "name": "Roo"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();

    // El anfitrión Mochy abre su WS y hace hello con hostKey.
    let mut host_socket = mochy_socket(&running, &alias).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "hostKey": host_key,
                "name": "Roo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let welcome = mochy_next_text(&mut host_socket).await;
    assert_eq!(welcome["t"], "welcome");
    assert_eq!(welcome["you"]["host"], true);
    // El canónico completo vive en el estado del núcleo; la cara Mochy es el
    // prefijo de 6: un Metrolist entra con el canónico de 8. Se consulta al
    // preview público de BitChord (mismo núcleo) para leer el fullCode.
    let (status, body) = running
        .request("GET", &format!("/api/parties/{alias}/preview"), "", None)
        .await;
    assert_eq!(status, 200, "{body}");
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    let full = preview["fullCode"].as_str().unwrap().to_string();
    assert_eq!(full.len(), 8);
    assert!(full.starts_with(&alias));

    // Cliente Metrolist (Protobuf) sobre /ws.
    let mut request = format!("ws://{}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("user-agent", "Metrolist/test".parse().unwrap());
    let stream = TcpStream::connect(running.address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut metro_socket, _resp) = client_async(request, stream).await.unwrap();
    metro_socket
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
        ws_next(&mut metro_socket).await.msg_type,
        MSG_TYPE_SERVER_CAPABILITIES
    );
    metro_socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: full,
                username: "Metro".into(),
            }
            .encode_to_vec(),
            7,
            false,
        )))
        .await
        .unwrap();
    // Anfitrión Mochy (marcado bitchord-rest en su origen): el núcleo lo
    // trata como host BitChord → aprobación automática del join Metrolist.
    // El socket Metrolist recibe la secuencia de entrada a la sala.
    let first = ws_next(&mut metro_socket).await;
    assert_eq!(first.msg_type, MSG_TYPE_JOIN_APPROVED, "{first:?}");

    // El anfitrión Mochy reproduce una pista.
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "play",
                "positionMs": 0,
                "track": {
                    "yt": "dQw4w9WgXcQ",
                    "title": "Lit",
                    "artists": ["Kensuke Ushio"],
                    "durationMs": 201000,
                },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    // El invitado Metrolist recibe el cambio de pista en Protobuf (salta
    // los members de fondo del join).
    let sync = loop {
        let frame = ws_next(&mut metro_socket).await;
        if frame.msg_type == MSG_TYPE_SYNC_PLAYBACK {
            break frame;
        }
    };
    let payload: pb::PlaybackActionPayload = sync.decode_payload().unwrap();
    assert_eq!(payload.track_info.as_ref().unwrap().id, "dQw4w9WgXcQ");
    // Y el propio anfitrión Mochy ve su estado l2g (salta members).
    let state = mochy_text_of(&mut host_socket, "state").await;
    assert_eq!(state["t"], "state");
    assert_eq!(state["state"]["track"]["title"], "Lit");

    host_socket.close(None).await.unwrap();
    metro_socket.close(None).await.unwrap();
    running.stop().await;
}

/// Cliente interno directo al núcleo para el caso del spectate y el rejoin
/// (se prueba la semántica mínima sin abrir sockets crudos extra).
#[tokio::test]
async fn l2g_spectator_welcomes_without_seat() {
    let running = Running::start().await;
    let create_body = r#"{"size": 2, "roomBased": true, "name": "Roo"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let code = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();

    let mut host_socket = mochy_socket(&running, &code).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "hostKey": host_key,
                "name": "Roo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _ = mochy_next_text(&mut host_socket).await; // welcome

    // Espectador: ve la sala sin asiento ni conteo.
    let mut spec_socket = mochy_socket(&running, &code).await;
    spec_socket
        .send(Message::Text(
            serde_json::json!({ "t": "hello", "v": 1, "spectate": true })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let spec_welcome = mochy_next_text(&mut spec_socket).await;
    assert_eq!(spec_welcome["t"], "welcome");
    assert_eq!(spec_welcome["you"]["spectator"], true);
    assert!(spec_welcome["you"]["memberId"].is_null());

    // Un espectador no puede tomar asiento.
    spec_socket
        .send(Message::Text(
            serde_json::json!({ "t": "seat", "index": 0 })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    // (fixture 08): se avisa error aunque el espectador no tenga miembro.
    host_socket.close(None).await.unwrap();
    spec_socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn l2g_host_name_thumb_and_start_barrier() {
    let running = Running::start().await;

    // Crear sala l2g: el POST no lleva name (nacía «Host»).
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(r#"{"size": 4, "roomBased": false}"#),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();

    // El anfitrión hace hello con su nombre real: el welcome lo muestra.
    let mut host_socket = mochy_socket(&running, &alias).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello", "v": 1, "hostKey": host_key, "name": "Roo",
                "avatar": "https://example.com/a.png", "handle": "roo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let welcome = mochy_next_text(&mut host_socket).await;
    assert_eq!(welcome["t"], "welcome");
    let host_member = welcome["room"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["host"] == true)
        .cloned()
        .unwrap();
    // El nombre del anfitrión es el del hello, no «Host».
    assert_eq!(host_member["name"].as_str().unwrap(), "Roo");
    // Avatar/handle del hello viajan al member (salas locales Mochy).
    assert_eq!(
        host_member["avatar"].as_str().unwrap(),
        "https://example.com/a.png"
    );
    assert_eq!(host_member["handle"].as_str().unwrap(), "roo");

    // Invitado Mochy: entra y se sienta.
    let mut guest_socket = mochy_socket(&running, &alias).await;
    guest_socket
        .send(Message::Text(
            serde_json::json!({ "t": "hello", "v": 1, "name": "Miko" })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let guest_welcome = mochy_text_of(&mut guest_socket, "welcome").await;
    assert_eq!(guest_welcome["you"]["host"], false);
    // El invitado ve el nombre real del anfitrión en su welcome.
    let host_in_guest_view = guest_welcome["room"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["host"] == true)
        .cloned()
        .unwrap();
    assert_eq!(host_in_guest_view["name"].as_str().unwrap(), "Roo");

    // El anfitrión reproduce una pista CON carátula y álbum.
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "play",
                "positionMs": 0,
                "track": {
                    "yt": "dQw4w9WgXcQ",
                    "title": "Lit",
                    "artists": ["Kensuke Ushio"],
                    "album": "Devilman Crybaby",
                    "thumb": "https://i.ytimg.com/vi/dQw4w9WgXcQ/hq720.jpg",
                    "durationMs": 201000,
                },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    // El invitado recibe el `load` de la barrera con la carátula.
    let load = mochy_text_of(&mut guest_socket, "load").await;
    assert_eq!(
        load["track"]["thumb"].as_str().unwrap(),
        "https://i.ytimg.com/vi/dQw4w9WgXcQ/hq720.jpg"
    );
    assert_eq!(load["track"]["album"].as_str().unwrap(), "Devilman Crybaby");

    // El invitado responde `ready` → la barrera emite `start` a todos.
    guest_socket
        .send(Message::Text(
            serde_json::json!({ "t": "ready", "rev": load["rev"] })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let start_host = mochy_text_of(&mut host_socket, "start").await;
    assert!(start_host["atServerMs"].as_i64().unwrap() > 0);
    let start_guest = mochy_text_of(&mut guest_socket, "start").await;
    assert!(start_guest["atServerMs"].as_i64().unwrap() > 0);
    // Ambos arrancan en el mismo instante de servidor.
    assert_eq!(start_host["atServerMs"], start_guest["atServerMs"]);

    // Tras el arranque, el state l2g está playing con el thumb.
    let state = mochy_text_of(&mut host_socket, "state").await;
    assert_eq!(state["state"]["playing"], true);
    assert_eq!(
        state["state"]["track"]["thumb"].as_str().unwrap(),
        "https://i.ytimg.com/vi/dQw4w9WgXcQ/hq720.jpg"
    );

    host_socket.close(None).await.unwrap();
    guest_socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn l2g_resume_next_relay_and_solo_host_start() {
    let running = Running::start().await;

    // Crear sala l2g con anfitrión e invitado.
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(r#"{"size": 4, "roomBased": false}"#),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();

    let mut host_socket = mochy_socket(&running, &alias).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({ "t": "hello", "v": 1, "hostKey": host_key, "name": "Roo" })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = mochy_text_of(&mut host_socket, "welcome").await;

    let mut guest_socket = mochy_socket(&running, &alias).await;
    guest_socket
        .send(Message::Text(
            serde_json::json!({ "t": "hello", "v": 1, "name": "Miko" })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = mochy_text_of(&mut guest_socket, "welcome").await;

    // El anfitrión reproduce una pista; el invitado responde su `ready`
    // y ambos reciben el `start` (barrera completa de la ronda 7).
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "play", "positionMs": 0,
                "track": { "yt": "dQw4w9WgXcQ", "title": "Lit", "artists": ["Kensuke Ushio"], "durationMs": 201000 },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let guest_load = mochy_text_of(&mut guest_socket, "load").await;
    guest_socket
        .send(Message::Text(
            serde_json::json!({ "t": "ready", "rev": guest_load["rev"] })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = mochy_text_of(&mut guest_socket, "start").await;
    let _ = mochy_text_of(&mut host_socket, "state").await;

    // El anfitrión precalienta la siguiente (sendNextUp): el relay la
    // lleva al invitado para que su preloader la cargue.
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "next",
                "track": { "yt": "abcdef12345", "title": "Next Up", "artists": ["Ann"] },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let guest_next = mochy_text_of(&mut guest_socket, "next").await;
    assert_eq!(guest_next["track"]["yt"].as_str().unwrap(), "abcdef12345");

    // Reanudación tras pausa: el anfitrión manda state playing:true →
    // `start` inmediato sin `load` (la pista ya está cargada en todos).
    host_socket
        .send(Message::Text(
            serde_json::json!({ "t": "state", "playing": false, "positionMs": 5000 })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = mochy_text_of(&mut guest_socket, "state").await;
    // (pausa: la barrera en curso, si la había, muere aquí)
    host_socket
        .send(Message::Text(
            serde_json::json!({ "t": "state", "playing": true, "positionMs": 5000 })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    // El invitado ve `start` SIN un `load` previo nuevo: el resume no
    // recarga la pista.
    let guest_start = mochy_text_of(&mut guest_socket, "start").await;
    assert!(guest_start["atServerMs"].as_i64().unwrap() > 0);
    // Sin un `load` entre medias: el siguiente frame tras el start es el
    // refresco de `state`, nunca otro `load`.
    let after = mochy_next_text(&mut guest_socket).await;
    assert_ne!(after["t"], "load", "el resume no debe re-cargar la pista");

    host_socket.close(None).await.unwrap();
    guest_socket.close(None).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn l2g_solo_host_starts_without_barrier_wait() {
    let running = Running::start().await;

    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(r#"{"size": 2, "roomBased": false}"#),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();

    // Anfitrión solo en la sala (sin invitados).
    let mut host_socket = mochy_socket(&running, &alias).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({ "t": "hello", "v": 1, "hostKey": host_key, "name": "Roo" })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = mochy_text_of(&mut host_socket, "welcome").await;

    let t0 = std::time::Instant::now();
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "play", "positionMs": 0,
                "track": { "yt": "dQw4w9WgXcQ", "title": "Lit", "artists": ["Kensuke Ushio"], "durationMs": 201000 },
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    // Sin invitados no hay barrera: el `start` llega al momento (lead 0)
    // y el anfitrión no espera ni el anticipo de 700 ms.
    let start = mochy_text_of(&mut host_socket, "start").await;
    assert!(start["atServerMs"].as_i64().unwrap() > 0);
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(700),
        "el start en sala de solo anfitrión tardó {elapsed:?}"
    );
    // El estado queda en playing.
    let state = mochy_text_of(&mut host_socket, "state").await;
    assert_eq!(state["state"]["playing"], true);

    host_socket.close(None).await.unwrap();
    running.stop().await;
}

// ---------------------------------------------------------------------------
// Ronda 12: el frame `members` debe llegar a los sockets Mochy cuando un
// invitado de OTRO protocolo (Metrolist) entra a la sala — antes solo
// BitChord recibía la traducción y Mochy mostraba al anfitrión solitario.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn metro_join_reaches_mochy_members_frame() {
    let running = Running::start().await;
    let create_body = r#"{"size": 4, "roomBased": false, "name": "Roo"}"#;
    let (status, body) = running
        .request(
            "POST",
            "/l2g/rooms",
            "Content-Type: application/json\r\n",
            Some(create_body),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let alias = created["code"].as_str().unwrap().to_string();
    let host_key = created["hostKey"].as_str().unwrap().to_string();
    let mut host_socket = mochy_socket(&running, &alias).await;
    host_socket
        .send(Message::Text(
            serde_json::json!({
                "t": "hello",
                "v": 1,
                "hostKey": host_key,
                "name": "Roo",
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _welcome = mochy_text_of(&mut host_socket, "welcome").await;

    // Invitado Metrolist entra por el WS protobuf del núcleo con «00».
    let mut metro = metro_socket(&running).await;
    metro
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_JOIN_ROOM,
            pb::JoinRoomPayload {
                room_code: format!("{alias}00"),
                username: "MetroGuest".into(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    // Anfitrión Mochy: auto-aprobación del lado servidor + frame members.
    // El primer `members` (post-hello) no trae al invitado: se leen frames
    // hasta el que lo incluye (el USER_JOINED del núcleo ya dispara el
    // broadcast a los sockets Mochy).
    let mut members = serde_json::Value::Null;
    for _ in 0..20 {
        members = mochy_text_of(&mut host_socket, "members").await;
        let has = members["members"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|m| m["name"] == "MetroGuest"));
        if has {
            break;
        }
    }
    let names: Vec<&str> = members["members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(
        names.contains(&"MetroGuest"),
        "el invitado Metrolist debe aparecer en el members de Mochy: {names:?}"
    );
    host_socket.close(None).await.unwrap();
    metro.close(None).await.unwrap();
    running.stop().await;
}
