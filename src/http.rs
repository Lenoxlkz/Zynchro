use crate::{
    config::*,
    policy::UaTier,
    server::Server,
    wire::{self, pb},
};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    time::{Instant, Sleep},
};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

type Body = Full<Bytes>;
fn response(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Full::new(body.into()))
        .unwrap()
}
fn plain(status: StatusCode, body: impl Into<Bytes>) -> Response<Body> {
    let mut response = response(status, "text/plain; charset=utf-8", body);
    response.headers_mut().insert(
        "x-content-type-options",
        header::HeaderValue::from_static("nosniff"),
    );
    response
}
fn add_cors_headers(response: &mut Response<Body>, origin: &str) {
    if let Ok(value) = header::HeaderValue::from_str(origin) {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, value);
    }
    response
        .headers_mut()
        .insert(header::VARY, header::HeaderValue::from_static("Origin"));
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        header::HeaderValue::from_static("GET, POST, OPTIONS"),
    );
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        header::HeaderValue::from_static("Content-Type, Authorization"),
    );
}
fn upgrade_error(status: StatusCode) -> Response<Body> {
    let mut response = plain(
        status,
        format!("{}\n", status.canonical_reason().unwrap_or("Error")),
    );
    response.headers_mut().insert(
        header::SEC_WEBSOCKET_VERSION,
        header::HeaderValue::from_static("13"),
    );
    if status == StatusCode::UPGRADE_REQUIRED {
        response.headers_mut().insert(
            header::UPGRADE,
            header::HeaderValue::from_static("websocket"),
        );
    }
    response
}
fn tokens(headers: &HeaderMap, name: header::HeaderName, expected: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| {
            token
                .trim_matches([' ', '\t'])
                .eq_ignore_ascii_case(expected)
        })
}
/// ¿La petición es un intento de upgrade WebSocket? Se usa para decidir el
/// alias de raíz: "/WS en /" comparte handler con "/ws" y "/ws/".
fn is_websocket_upgrade<B>(request: &Request<B>) -> bool {
    let headers = request.headers();
    request.method() == Method::GET
        && tokens(headers, header::CONNECTION, "upgrade")
        && tokens(headers, header::UPGRADE, "websocket")
        && headers.contains_key(header::SEC_WEBSOCKET_KEY)
}
fn valid_key(key: &str) -> bool {
    let bytes = key
        .bytes()
        .filter(|b| !matches!(b, b'\r' | b'\n'))
        .collect::<Vec<_>>();
    bytes.len() == 24
        && bytes.ends_with(b"==")
        && bytes[..22]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
}
fn origin_host(origin: &str) -> Option<&str> {
    if origin.bytes().any(|b| b < 32 || b == 127) {
        return None;
    }
    let rest = if let Some(rest) = origin.strip_prefix("//") {
        rest
    } else {
        let (scheme, rest) = origin.split_once("://")?;
        if !scheme.as_bytes().first()?.is_ascii_alphabetic()
            || !scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return None;
        }
        rest
    };
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit('@').next()?;
    // Go rejects malformed percent escapes even outside the authority.
    let mut bytes = origin.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%'
            && !(bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()))
        {
            return None;
        }
    }
    if authority.contains([' ', '\\']) || authority.is_empty() {
        return None;
    }
    if let Some((_, port)) = authority.rsplit_once(':')
        && !authority.ends_with(']')
        && !port.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some(authority)
}
pub fn validate_upgrade<B>(request: &Request<B>) -> Result<(), StatusCode> {
    validate_upgrade_with_origins(request, &[])
}

/// Upgrade WS: Origin ausente o same-host siempre; cross-origin solo
/// si está en `JAM_ALLOWED_ORIGINS` (ronda 25, como el Go).
pub fn validate_upgrade_with_origins<B>(
    request: &Request<B>,
    allowed_origins: &[String],
) -> Result<(), StatusCode> {
    let headers = request.headers();
    if !tokens(headers, header::CONNECTION, "upgrade") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !tokens(headers, header::UPGRADE, "websocket") {
        return Err(StatusCode::UPGRADE_REQUIRED);
    }
    if request.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if !tokens(headers, header::SEC_WEBSOCKET_VERSION, "13") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let origin_raw = origin.to_str().unwrap_or_default();
        if allowed_origins.iter().any(|o| o == origin_raw) {
            // Origen web permitido explícitamente.
        } else {
            let origin = origin.to_str().ok().and_then(origin_host);
            let host = request
                .uri()
                .authority()
                .map(|a| a.as_str())
                .or_else(|| headers.get(header::HOST).and_then(|v| v.to_str().ok()))
                .unwrap_or("");
            if !origin.is_some_and(|origin| origin.eq_ignore_ascii_case(host)) {
                return Err(StatusCode::FORBIDDEN);
            }
        }
    }
    let key = headers
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !valid_key(key) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

struct Reservation {
    server: Arc<Server>,
    source: String,
}
impl Reservation {
    fn acquire(server: Arc<Server>, source: String) -> Result<Self, Response<Body>> {
        {
            let mut registry = server.registry.write();
            if server.shutting_down.load(Ordering::Acquire) {
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server restarting\n",
                ));
            }
            if registry.clients.len() >= MAX_CLIENTS {
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server at connection capacity\n",
                ));
            }
            let count = registry.sources.entry(source.clone()).or_default();
            if *count >= MAX_CONNECTIONS_PER_SOURCE {
                return Err(plain(
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many connections\n",
                ));
            }
            *count += 1;
            if registry.slots >= MAX_CLIENTS {
                release_source(&mut registry.sources, &source);
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server at connection capacity\n",
                ));
            }
            registry.slots += 1;
        }
        Ok(Self { server, source })
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut registry = self.server.registry.write();
        registry.slots -= 1;
        release_source(&mut registry.sources, &self.source);
    }
}
struct HttpPermit {
    server: Arc<Server>,
    source: String,
}
impl HttpPermit {
    fn acquire(server: Arc<Server>, source: String) -> Result<Self, Response<Body>> {
        {
            let mut inflight = server.http_inflight.lock();
            if inflight.0 >= MAX_HTTP_REQUESTS {
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server at request capacity\n",
                ));
            }
            let count = inflight.1.entry(source.clone()).or_default();
            if *count >= MAX_HTTP_REQUESTS_PER_SOURCE {
                return Err(plain(StatusCode::TOO_MANY_REQUESTS, "too many requests\n"));
            }
            *count += 1;
            inflight.0 += 1;
        }
        Ok(Self { server, source })
    }
}
impl Drop for HttpPermit {
    fn drop(&mut self) {
        let mut inflight = self.server.http_inflight.lock();
        inflight.0 = inflight.0.saturating_sub(1);
        release_source(&mut inflight.1, &self.source);
    }
}
fn release_source(sources: &mut std::collections::HashMap<String, usize>, source: &str) {
    if let Some(count) = sources.get_mut(source) {
        *count -= 1;
        if *count == 0 {
            sources.remove(source);
        }
    }
}
impl Server {
    /// Fuente real de la petición (IP del peer, o cf-connecting-ip tras
    /// proxy de confianza): la misma que usan los upgrades WS para los
    /// límites por fuente. Los pseudo-clientes REST la heredan para no
    /// saltarse el límite de creación de salas (ronda 17).
    fn request_source(&self, request: &Request<Incoming>, peer: SocketAddr) -> String {
        extract_request_source(
            &peer.to_string(),
            request
                .headers()
                .get("cf-connecting-ip")
                .and_then(|h| h.to_str().ok()),
            &self.config.trusted_proxies,
        )
    }
    /// CORS como el Go (ronda 25): preflight OPTIONS interceptado en
    /// cualquier ruta (403 si Origin no permitido, 204 en caso
    /// contrario) y headers solo si Origin ∈ JAM_ALLOWED_ORIGINS.
    /// Sin Origin (nativos) todo sigue igual.
    async fn route(
        self: Arc<Self>,
        request: Request<Incoming>,
        peer: SocketAddr,
        upgraded: Arc<AtomicBool>,
        admin_digest: Option<[u8; 32]>,
    ) -> Result<Response<Body>, Infallible> {
        let origin = request
            .headers()
            .get(header::ORIGIN)
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let allowed =
            !origin.is_empty() && self.config.allowed_origins.iter().any(|o| o == &origin);
        if request.method() == Method::OPTIONS {
            if !origin.is_empty() && !allowed {
                return Ok(plain(StatusCode::FORBIDDEN, "origin not allowed\n"));
            }
            let mut response = Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(Full::new(Bytes::new()))
                .unwrap();
            if allowed {
                add_cors_headers(&mut response, &origin);
            }
            return Ok(response);
        }
        // Cota HTTP plana (ronda 26): global y por fuente real.
        let source = self.request_source(&request, peer);
        let _permit = match HttpPermit::acquire(self.clone(), source) {
            Ok(permit) => permit,
            Err(response) => return Ok(response),
        };
        let mut response = self
            .route_inner(request, peer, upgraded, admin_digest)
            .await?;
        // Stats/badge ya fuerzan ACAO *; no pisarlo.
        if allowed
            && !response
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        {
            add_cors_headers(&mut response, &origin);
        }
        Ok(response)
    }

    async fn route_inner(
        self: Arc<Self>,
        mut request: Request<Incoming>,
        peer: SocketAddr,
        upgraded: Arc<AtomicBool>,
        admin_digest: Option<[u8; 32]>,
    ) -> Result<Response<Body>, Infallible> {
        let response = match request.uri().path() {
            "/health" => response(StatusCode::OK, "application/json", "{\"status\":\"ok\"}\n"),
            "/uas" if admin_digest.is_some() => {
                if request.method() != Method::GET {
                    let mut response =
                        plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n");
                    response
                        .headers_mut()
                        .insert(header::ALLOW, header::HeaderValue::from_static("GET"));
                    response
                } else {
                    let token = request
                        .headers()
                        .get(header::AUTHORIZATION)
                        .map(|h| h.as_bytes())
                        .unwrap_or_default();
                    let token = token.strip_prefix(b"Bearer ").unwrap_or(token);
                    let supplied: [u8; 32] = Sha256::digest(token).into();
                    if !bool::from(supplied.ct_eq(&admin_digest.unwrap())) {
                        plain(StatusCode::UNAUTHORIZED, "unauthorized\n")
                    } else {
                        let store = self.store.clone();
                        match tokio::task::spawn_blocking(move || store.user_agent_counts()).await {
                            Ok(Ok(counts)) => match serde_json::to_vec(&counts) {
                                Ok(mut bytes) => {
                                    bytes.push(b'\n');
                                    response(StatusCode::OK, "application/json", bytes)
                                }
                                Err(_) => plain(
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    "failed to read User-Agent database\n",
                                ),
                            },
                            _ => plain(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "failed to read User-Agent database\n",
                            ),
                        }
                    }
                }
            }
            // Alias de raíz para el WebSocket metroproto. El cliente de
            // Metrolist usa la URL del servidor LITERAL: su valor por
            // defecto es "wss://host/ws", pero una personalizada "wss://host"
            // (sin camino) es igualmente válida para la app, que NO añade
            // "/ws" por su cuenta. Sin este alias el handshake cae en "/" y
            // el router responde 404 → "Handshake exception, expected status
            // code 101 but was 404". "/ws" y "/ws/" (barra final) se aceptan
            // incondicionalmente para preservar sus errores 400/429 actuales.
            path if path == "/ws"
                || path == "/ws/"
                || (path == "/" && is_websocket_upgrade(&request)) =>
            {
                let source = extract_request_source(
                    &peer.to_string(),
                    request
                        .headers()
                        .get("cf-connecting-ip")
                        .and_then(|h| h.to_str().ok()),
                    &self.config.trusted_proxies,
                );
                let reservation = match Reservation::acquire(self.clone(), source.clone()) {
                    Ok(reservation) => reservation,
                    Err(response) => return Ok(response),
                };
                if let Err(status) =
                    validate_upgrade_with_origins(&request, &self.config.allowed_origins)
                {
                    return Ok(upgrade_error(status));
                }
                let key = request.headers().get(header::SEC_WEBSOCKET_KEY).unwrap();
                let accept = derive_accept_key(key.as_bytes());
                let ua = request
                    .headers()
                    .get(header::USER_AGENT)
                    .map(|h| String::from_utf8_lossy(h.as_bytes()).into_owned())
                    .unwrap_or_default();
                let upgrade = hyper::upgrade::on(&mut request);
                let server = self.clone();
                tokio::spawn(async move {
                    let _reservation = reservation;
                    let Ok(upgraded) = upgrade.await else {
                        return;
                    };
                    let Ok(parts) = upgraded.downcast::<TokioIo<HttpIo>>() else {
                        return;
                    };
                    let mut stream = parts.io.into_inner().stream;
                    let client = server.new_client(source, &ua);
                    if let Err(failure) = server.store.record_user_agent_async(&ua).await {
                        tracing::warn!(%failure, "Failed to record User-Agent");
                    }
                    if client.tier == UaTier::Block {
                        let payload = wire::encode_error(&pb::ErrorPayload {
                            code: "blocked_client".into(),
                            message: BLOCKED_CLIENT_MESSAGE.into(),
                        });
                        let message = wire::encode_envelope(MSG_TYPE_ERROR, payload, 0, false);
                        let _ = crate::websocket::write_bytes(
                            &stream,
                            &crate::websocket::frame(&message),
                        )
                        .await;
                        let reason = BLOCK_CLOSE_REASON.as_bytes();
                        let mut close = vec![0x88, (reason.len() + 2) as u8, 3, 240];
                        close.extend_from_slice(reason);
                        let _ = crate::websocket::write_bytes(&stream, &close).await;
                        let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
                        return;
                    }
                    {
                        let mut registry = server.registry.write();
                        if server.shutting_down.load(Ordering::Acquire)
                            || registry.clients.len() >= MAX_CLIENTS
                        {
                            return;
                        }
                        registry
                            .clients
                            .insert(client.connection_id, client.clone());
                    }
                    crate::websocket::run(server, client, stream, parts.read_buf).await;
                });
                upgraded.store(true, Ordering::Release);
                Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header(header::CONNECTION, "Upgrade")
                    .header(header::UPGRADE, "websocket")
                    .header(header::SEC_WEBSOCKET_ACCEPT, accept)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            "/healthz" => self.bc_healthz(),
            "/api/time" => self.bc_time(),
            "/api/presence" => {
                if request.method() != Method::POST {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                let source = self.request_source(&request, peer);
                self.clone().bc_presence(&mut request, source).await
            }
            "/api/stats/live" => {
                if request.method() != Method::GET && request.method() != Method::HEAD {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                self.bc_stats_live()
            }
            "/api/stats/live/badge.svg" => {
                if request.method() != Method::GET && request.method() != Method::HEAD {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                self.bc_stats_badge()
            }
            path if path.starts_with("/invite/") => {
                if request.method() != Method::GET && request.method() != Method::HEAD {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                let code = path.trim_start_matches("/invite/").to_string();
                self.bc_invite(&code, &request)
            }
            // Protocolo Mochy (l2g): la app antepone /l2g al servidor elegido.
            "/l2g/health" => self.mochy_health(),
            "/l2g/rooms" => {
                if request.method() != Method::POST {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                let source = self.request_source(&request, peer);
                self.clone().mochy_create_room(&mut request, source).await
            }
            path if path.starts_with("/l2g/rooms/") => {
                let rest = path.trim_start_matches("/l2g/rooms/").to_string();
                if request.method() != Method::GET {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                if let Some(code) = rest.strip_suffix("/ws") {
                    // Upgrade del WebSocket l2g del protocolo Mochy.
                    match self.mochy_ws_upgrade(request, peer, code).await {
                        Ok(response) => response,
                        Err(response) => return Ok(response),
                    }
                } else {
                    let source = self.request_source(&request, peer);
                    self.mochy_room_info(&rest, &request, &source)
                }
            }
            "/api/parties" => {
                if request.method() != Method::POST {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                let source = self.request_source(&request, peer);
                self.clone().bc_create_party(&mut request, source).await
            }
            path if path.starts_with("/api/parties/") => {
                let rest = path.trim_start_matches("/api/parties/").to_string();
                if request.method() == Method::POST {
                    if let Some(code) = rest.strip_suffix("/join") {
                        let code = code.to_string();
                        let source = self.request_source(&request, peer);
                        self.clone()
                            .bc_join_party(&mut request, &code, source)
                            .await
                    } else if let Some(code) = rest.strip_suffix("/leave") {
                        let headers = request.headers().clone();
                        self.bc_leave_party(&headers, code).await
                    } else {
                        crate::bitchord_api::bc_method_not_allowed_for(request.method())
                    }
                } else if request.method() == Method::GET
                    && !rest.ends_with("/join")
                    && !rest.ends_with("/leave")
                {
                    let headers = request.headers().clone();
                    let source = self.request_source(&request, peer);
                    self.bc_party_snapshot_rest(&headers, &rest, &source)
                } else {
                    crate::bitchord_api::bc_method_not_allowed_for(request.method())
                }
            }
            path if path.starts_with("/api/parties") && path.ends_with("/preview") => {
                if request.method() != Method::GET {
                    return Ok(crate::bitchord_api::bc_method_not_allowed_for(
                        request.method(),
                    ));
                }
                let code = path.trim_start_matches("/api/parties/");
                let code = code.strip_suffix("/preview").unwrap_or(code);
                self.bc_preview_party(code, &self.request_source(&request, peer))
            }
            path if path.starts_with("/api/parties") => {
                plain(StatusCode::NOT_FOUND, "404 page not found\n")
            }
            path if path.starts_with("/ws/parties/") => {
                let raw_code = path.trim_start_matches("/ws/parties/");
                let token = crate::bitchord_api::socket_token(request.headers());
                if token.is_empty() {
                    return Ok(crate::bitchord_api::bc_ws_text_error(
                        StatusCode::UNAUTHORIZED,
                        "missing token",
                    ));
                }
                // Alias de 6 (o canónico de 8) → sala viva por prefijo único.
                let code = {
                    let registry = self.registry.read();
                    let normalized = crate::codes::normalize_code(raw_code);
                    if !crate::codes::is_valid_code(&normalized) {
                        None
                    } else {
                        crate::codes::resolve_alias(
                            &normalized,
                            registry.rooms.keys().map(String::as_str),
                        )
                    }
                };
                let Some(code) = code else {
                    return Ok(crate::bitchord_api::bc_ws_text_error(
                        StatusCode::NOT_FOUND,
                        "no such party",
                    ));
                };
                // El subprotocolo solo se refleja si el cliente lo ofreció
                // (un 101 con protocolo no solicitado rompe clientes estrictos).
                let offered_protocols = request
                    .headers()
                    .get(header::SEC_WEBSOCKET_PROTOCOL)
                    .and_then(|h| h.to_str().ok())
                    .map(|value| {
                        value
                            .split(',')
                            .map(str::trim)
                            .any(|p| p == crate::bitchord_api::BC_SUBPROTOCOL)
                    })
                    .unwrap_or(false);
                let source = extract_request_source(
                    &peer.to_string(),
                    request
                        .headers()
                        .get("cf-connecting-ip")
                        .and_then(|h| h.to_str().ok()),
                    &self.config.trusted_proxies,
                );
                let reservation = match Reservation::acquire(self.clone(), source.clone()) {
                    Ok(reservation) => reservation,
                    Err(response) => return Ok(response),
                };
                if let Err(status) =
                    validate_upgrade_with_origins(&request, &self.config.allowed_origins)
                {
                    return Ok(upgrade_error(status));
                }
                // Validar token y sala ANTES del upgrade. Un token de sesión
                // DESCONECTADA (gracia de 15 min) también es válido aquí: el
                // cliente BitChord reintenta el WS con el token viejo y solo
                // un frame JSON `error`/`bye` lo saca de "Reconectando…", así
                // que el upgrade se acepta y el `reconnect` del núcleo se
                // completa tras el 101 (como el WS de Metrolist). Un token
                // desconocido se rechaza con 401 pre-upgrade como antes.
                let member = {
                    let registry = self.registry.read();
                    registry
                        .active_tokens
                        .get(&token)
                        .cloned()
                        .filter(|c| c.room().is_some_and(|r| r.code == code))
                };
                // Unión pendiente de aprobación (host Metrolist con el 1.1
                // desactivado): el token ya está indexado a la sala aunque el
                // cliente aún no ocupa el asiento. Se acepta el upgrade: el
                // socket abre y recibe `members`/`state` cuando el host lo
                // aprueba (el `welcome` se envía al hallar el asiento).
                let pending_member = member.is_none()
                    && !{
                        let registry = self.registry.read();
                        registry.sessions.contains_key(&token)
                    }
                    && {
                        let registry = self.registry.read();
                        registry
                            .room_tokens
                            .get(&code)
                            .is_some_and(|tokens| tokens.contains(&token))
                    };
                let mut session_reconnect: Option<crate::model::Session> = None;
                if member.is_none() && !pending_member {
                    let known_party = self.registry.read().rooms.contains_key(&code);
                    if !known_party {
                        return Ok(crate::bitchord_api::bc_ws_text_error(
                            StatusCode::NOT_FOUND,
                            "no such party",
                        ));
                    }
                    // Sesión desconectada dentro de la gracia: upgrade + reconnect.
                    let session = {
                        let registry = self.registry.read();
                        registry.sessions.get(&token).cloned()
                    };
                    match session {
                        Some(s) if s.room_code == code => session_reconnect = Some(s),
                        _ => {
                            return Ok(crate::bitchord_api::bc_ws_text_error(
                                StatusCode::UNAUTHORIZED,
                                "bad token",
                            ));
                        }
                    }
                }
                let key = request.headers().get(header::SEC_WEBSOCKET_KEY).unwrap();
                let accept = derive_accept_key(key.as_bytes());
                let ua = request
                    .headers()
                    .get(header::USER_AGENT)
                    .map(|h| String::from_utf8_lossy(h.as_bytes()).into_owned())
                    .unwrap_or_default();
                // Ruta de reconexión por sesión desconectada: el núcleo fabrica
                // el cliente a partir de la sesión y completa el `reconnect`
                // tras el 101. El bucle JSON resultante es el mismo que el de
                // un socket vivo (`run_bitchord_socket`).
                if let Some(session) = session_reconnect {
                    let upgrade = hyper::upgrade::on(&mut request);
                    let server = self.clone();
                    tokio::spawn(async move {
                        let _reservation = reservation;
                        let Ok(upgraded) = upgrade.await else {
                            return;
                        };
                        let Ok(parts) = upgraded.downcast::<TokioIo<HttpIo>>() else {
                            return;
                        };
                        let stream = parts.io.into_inner().stream;
                        let _ = server.store.record_user_agent_async(&ua).await;
                        crate::bitchord_api::bc_reconnect_socket(
                            server,
                            session,
                            token,
                            stream,
                            parts.read_buf,
                        )
                        .await;
                    });
                } else {
                    let member = member.or_else(|| {
                        // Miembro pendiente de aprobación: el token indexado
                        // apunta al cliente en espera (join_room lo dejó en
                        // active_tokens); reusar su asiento para el socket.
                        let registry = self.registry.read();
                        registry.active_tokens.get(&token).cloned()
                    });
                    let Some(member) = member else {
                        return Ok(crate::bitchord_api::bc_ws_text_error(
                            StatusCode::UNAUTHORIZED,
                            "bad token",
                        ));
                    };
                    let upgrade = hyper::upgrade::on(&mut request);
                    let server = self.clone();
                    tokio::spawn(async move {
                        let _reservation = reservation;
                        let Ok(upgraded) = upgrade.await else {
                            return;
                        };
                        let Ok(parts) = upgraded.downcast::<TokioIo<HttpIo>>() else {
                            return;
                        };
                        let mut stream = parts.io.into_inner().stream;
                        let _ = server.store.record_user_agent_async(&ua).await;
                        if member.is_closed() {
                            let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
                            return;
                        }
                        // Marca el cliente como adaptador BitChord para que el
                        // broadcast del núcleo le envíe frames JSON y no Protobuf.
                        member.mark_bitchord();
                        // Sesión reconectada: el bucle JSON del socket puentea al
                        // núcleo (que ya conoce al miembro por su token).
                        crate::bitchord_api::run_bitchord_socket(
                            server.clone(),
                            member,
                            stream,
                            parts.read_buf,
                        )
                        .await;
                    });
                }
                upgraded.store(true, Ordering::Release);
                let mut response = Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header(header::CONNECTION, "Upgrade")
                    .header(header::UPGRADE, "websocket")
                    .header(header::SEC_WEBSOCKET_ACCEPT, accept);
                if offered_protocols {
                    response = response.header(
                        header::SEC_WEBSOCKET_PROTOCOL,
                        header::HeaderValue::from_static(crate::bitchord_api::BC_SUBPROTOCOL),
                    );
                }
                response.body(Full::new(Bytes::new())).unwrap()
            }
            // GET / sin upgrade: info del servicio para navegadores. La
            // compatibilidad con el cliente oficial es /ws (arriba, mismo
            // brazo por el guard de upgrade).
            "/" if request.method() == Method::GET => {
                let body = serde_json::json!({
                    "service": "zynchro",
                    "protocols": ["metrolist", "bitchord", "mochy-l2g"],
                    "metrolist_ws": "/ws",
                    "bitchord_ws": "/ws/parties/{code}",
                    "health": "/healthz",
                });
                match serde_json::to_vec(&body) {
                    Ok(mut bytes) => {
                        bytes.push(b'\n');
                        response(StatusCode::OK, "application/json", bytes)
                    }
                    Err(_) => plain(StatusCode::INTERNAL_SERVER_ERROR, "internal error\n"),
                }
            }
            _ => plain(StatusCode::NOT_FOUND, "404 page not found\n"),
        };
        Ok(response)
    }

    /// Upgrade del WebSocket l2g de Mochy: `/l2g/rooms/{code}/ws`. A diferencia
    /// de BitChord, no hay token pre-upgrade — la app Mochy se autentica en el
    /// `hello` (hostKey / memberId / password) tras el 101, como su
    /// `LocalSocketServer` de referencia.
    async fn mochy_ws_upgrade(
        self: Arc<Self>,
        mut request: Request<hyper::body::Incoming>,
        peer: std::net::SocketAddr,
        raw_code: &str,
    ) -> Result<Response<Body>, Response<Body>> {
        let source = extract_request_source(
            &peer.to_string(),
            request
                .headers()
                .get("cf-connecting-ip")
                .and_then(|h| h.to_str().ok()),
            &self.config.trusted_proxies,
        );
        let Some((code, room)) = self.resolve_mochy_room(raw_code) else {
            // Upgrade a alias inexistente = intento fallido (ronda 21).
            let normalized = crate::codes::normalize_code(raw_code);
            if self.alias_join_blocked(&source, &normalized) {
                return Ok(crate::bitchord_api::bc_ws_text_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limited",
                ));
            }
            self.alias_join_failed(&source, &normalized);
            return Ok(crate::bitchord_api::bc_ws_text_error(
                StatusCode::NOT_FOUND,
                "no such room",
            ));
        };
        let _ = code;
        let reservation = match Reservation::acquire(self.clone(), source.clone()) {
            Ok(reservation) => reservation,
            Err(response) => return Ok(response),
        };
        if let Err(status) = validate_upgrade_with_origins(&request, &self.config.allowed_origins) {
            return Ok(upgrade_error(status));
        }
        let key = request.headers().get(header::SEC_WEBSOCKET_KEY).unwrap();
        let accept = derive_accept_key(key.as_bytes());
        let ua = request
            .headers()
            .get(header::USER_AGENT)
            .map(|h| String::from_utf8_lossy(h.as_bytes()).into_owned())
            .unwrap_or_default();
        // Cliente puente Mochy: la identidad nace aquí y el `hello` decide
        // si es anfitrión (hostKey), rejoin (memberId) o invitado/visitante.
        let client = match self.mochy_ws_client(&room.code, &source) {
            Some(client) => client,
            None => {
                return Ok(crate::bitchord_api::bc_ws_text_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_full",
                ));
            }
        };
        let upgrade = hyper::upgrade::on(&mut request);
        let server = self.clone();
        tokio::spawn(async move {
            let _reservation = reservation;
            let Ok(upgraded) = upgrade.await else {
                server.remove_client(&client).await;
                return;
            };
            let Ok(parts) = upgraded.downcast::<TokioIo<HttpIo>>() else {
                server.remove_client(&client).await;
                return;
            };
            let stream = parts.io.into_inner().stream;
            let _ = server.store.record_user_agent_async(&ua).await;
            crate::mochy_api::run_mochy_socket(server.clone(), client, stream, parts.read_buf)
                .await;
        });
        let mut response = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONNECTION, "Upgrade")
            .header(header::UPGRADE, "websocket")
            .header(header::SEC_WEBSOCKET_ACCEPT, accept)
            .body(Full::new(Bytes::new()))
            .unwrap();
        response.headers_mut().insert(
            "x-content-type-options",
            header::HeaderValue::from_static("nosniff"),
        );
        Ok(response)
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> io::Result<()> {
        let admin_digest = (!self.config.ua_admin_token.is_empty())
            .then(|| Sha256::digest(self.config.ua_admin_token.as_bytes()).into());
        let mut connections = tokio::task::JoinSet::new();
        let mut accept_backoff = std::time::Duration::from_millis(50);
        loop {
            let stop = self.stopped.notified();
            tokio::pin!(stop);
            stop.as_mut().enable();
            if self.shutting_down.load(Ordering::Acquire) {
                break;
            }
            tokio::select! { biased;
                _ = &mut stop => { if self.shutting_down.load(Ordering::Acquire) { break; } },
                Some(_) = connections.join_next(), if !connections.is_empty() => {},
                accepted = listener.accept() => {
                    // Backoff en EMFILE/ENFILE (ronda 21): sin descriptores
                    // libres, accept falla en caliente y antes el error
                    // mataba el servidor entero; ahora espera y reintenta.
                    let (stream, peer) = match accepted {
                        Ok(pair) => {
                            accept_backoff = std::time::Duration::from_millis(50);
                            pair
                        }
                        Err(e) => {
                            tracing::warn!(%e, "accept failed; backing off");
                            tokio::time::sleep(accept_backoff).await;
                            accept_backoff = (accept_backoff * 2)
                                .min(std::time::Duration::from_secs(1));
                            continue;
                        }
                    };
                    if connections.len() >= MAX_HTTP_CONNECTIONS {
                        drop(stream);
                        continue;
                    }
                    let _ = stream.set_nodelay(true);
                    let server = self.clone();
                    connections.spawn(async move {
                        let upgraded = Arc::new(AtomicBool::new(false));
                        let timing = Arc::new(parking_lot::Mutex::new(HeaderTiming { first: true, waiting: false, deadline: Instant::now() + READ_TIMEOUT }));
                        let io = HttpIo::new(stream, upgraded.clone(), timing.clone());
                        let service_server = server.clone();
                        let service = service_fn(move |request| service_server.clone().route(request, peer, upgraded.clone(), admin_digest));
                        let mut builder = hyper::server::conn::http1::Builder::new();
                        builder.timer(HeaderTimer(timing)).header_read_timeout(READ_TIMEOUT).max_buf_size(MAX_HEADER_BYTES);
                        let connection = builder.serve_connection(TokioIo::new(io), service).with_upgrades();
                        tokio::pin!(connection);
                        let stop = server.stopped.notified(); tokio::pin!(stop); stop.as_mut().enable();
                        if server.shutting_down.load(Ordering::Acquire) { connection.as_mut().graceful_shutdown(); }
                        tokio::select! {
                            _ = &mut connection => {},
                            _ = &mut stop => { connection.as_mut().graceful_shutdown(); let _ = tokio::time::timeout(HTTP_SHUTDOWN_TIMEOUT, &mut connection).await; },
                        }
                    });
                }
            }
        }
        let _ = tokio::time::timeout(HTTP_SHUTDOWN_TIMEOUT, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        Ok(())
    }
}

// Hyper owns HTTP deadlines; an upgrade disables them before WebSocket IO begins.
struct HttpIo {
    stream: TcpStream,
    upgraded: Arc<AtomicBool>,
    read: Pin<Box<Sleep>>,
    timing: Arc<parking_lot::Mutex<HeaderTiming>>,
    write: Option<Pin<Box<Sleep>>>,
}
impl HttpIo {
    fn new(
        stream: TcpStream,
        upgraded: Arc<AtomicBool>,
        timing: Arc<parking_lot::Mutex<HeaderTiming>>,
    ) -> Self {
        Self {
            stream,
            upgraded,
            read: Box::pin(tokio::time::sleep(READ_TIMEOUT)),
            timing,
            write: None,
        }
    }
}
impl AsyncRead for HttpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.upgraded.load(Ordering::Acquire) {
            let deadline = self.timing.lock().deadline;
            self.read.as_mut().reset(deadline);
            if self.read.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "HTTP read timeout",
                )));
            }
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        if result.is_ready() && buf.filled().len() > before {
            let mut timing = self.timing.lock();
            if timing.waiting {
                timing.waiting = false;
                timing.deadline = Instant::now() + READ_TIMEOUT;
            }
        }
        result
    }
}
impl AsyncWrite for HttpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.upgraded.load(Ordering::Acquire) {
            let timer = self
                .write
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(WRITE_TIMEOUT)));
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "HTTP write timeout",
                )));
            }
        }
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        if result.is_ready() {
            self.write = None;
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

struct HeaderTiming {
    first: bool,
    waiting: bool,
    deadline: Instant,
}
#[derive(Clone)]
struct HeaderTimer(Arc<parking_lot::Mutex<HeaderTiming>>);
struct HeaderSleep {
    timing: Arc<parking_lot::Mutex<HeaderTiming>>,
    sleep: Pin<Box<Sleep>>,
}
impl Future for HeaderSleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let deadline = self.timing.lock().deadline;
        self.sleep.as_mut().reset(deadline);
        self.sleep.as_mut().poll(cx)
    }
}
impl hyper::rt::Sleep for HeaderSleep {}
impl hyper::rt::Timer for HeaderTimer {
    fn sleep(&self, _duration: std::time::Duration) -> Pin<Box<dyn hyper::rt::Sleep>> {
        self.sleep_until(std::time::Instant::now())
    }
    fn sleep_until(&self, _deadline: std::time::Instant) -> Pin<Box<dyn hyper::rt::Sleep>> {
        let deadline = {
            let mut timing = self.0.lock();
            // Go allows 120 seconds between requests, then 60 for the whole read.
            timing.waiting = !timing.first;
            if !timing.first {
                timing.deadline = Instant::now() + IDLE_TIMEOUT;
            }
            timing.first = false;
            timing.deadline
        };
        Box::pin(HeaderSleep {
            timing: self.0.clone(),
            sleep: Box::pin(tokio::time::sleep_until(deadline)),
        })
    }
}
