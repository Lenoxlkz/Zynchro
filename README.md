# metrolist-bridge

[![CI](https://github.com/Lenoxlkz/metrolist-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/Lenoxlkz/metrolist-bridge/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-184%20passed-brightgreen)](#test-suite)
[![Rust](https://img.shields.io/badge/rust-1.100-orange)](./rust-toolchain.toml)
[![Deploy](https://img.shields.io/badge/deploy-Docker%20%7C%20Render%20%7C%20Railway%20%7C%20VPS-informational)](#deployment-render--railway--vps)

**A unified, protocol-hybrid room-music server in Rust.** Users of the
**Metrolist** and **BitChord** mobile apps connect to the *same instance on a
single port*, create shared rooms, and listen to synchronized music across
both platforms transparently — **no client modifications required** (both
apps let users point at a custom server URL).

Based on the source of [MetrolistGroup/metroserver] (fork), extended with the
REST + WebSocket/JSON protocol of BitChord ([kushagrasinghx/BitChord]) beside
the original WebSocket/Protobuf+gzip protocol.

---

## Table of contents

- [Architecture](#architecture)
- [Endpoints](#endpoints)
- [Test suite](#test-suite)
- [Run](#run)
- [Deployment (Render / Railway / VPS)](#deployment-render--railway--vps)
- [Client setup](#client-setup)
- [Beta-status notes](#beta-status-notes)
- [Fork changelog vs. metroserver](#fork-changelog-vs-metroserver)
- [Documentación en español](#documentación-en-español)

## Architecture

- **One TCP listener** (hyper 1.x + metroserver's hand-rolled dispatcher).
- **Protocol-agnostic core**: `Server` / `Room` / `RoomState` from metroserver
  remain the single source of truth per room.
- **Two adapters over the same core**:
  - **Metrolist**: `/ws` (also `/ws/` and a root `/` upgrade alias), binary
    Protobuf (`metroproto`) with gzip envelopes.
  - **BitChord**: REST (`/healthz`, `/api/time`, `POST /api/parties`,
    `/join`, `/leave`, `GET /api/parties/{code}` with Bearer, `/preview`) and
    `GET /ws/parties/{code}` authenticated via `Authorization: Bearer <token>`
    (or `bitchord.token.<hex>` subprotocol for browsers; `bitchord.v1` is only
    echoed when offered). JSON frames: `welcome`, `state` (also a 5-second
    heartbeat), `queue`, `members`, `activity`, `pong`, `error`, `bye`.
- **Bidirectional translation**: every core mutation is fanned out in each
  socket's native format — Protobuf+gzip to Metrolist sockets, JSON
  (camelCase, exact BitChord field names) to BitChord sockets, and back.
  Native BitChord controls (`setMaxMembers`, `roomLimits`, `setAutoplay`,
  `kick`) mutate the room extension directly under the same lock discipline
  as the core.
- **Per-app room codes, one canonical room**: Metrolist requires exactly 8
  alphanumeric characters to join; BitChord requires exactly 6. The bridge
  generates **canonical 8-char codes** (same alphabet, no `O/I/L`) and
  exposes to BitChord the **6-char alias = first 6 chars of the canonical** —
  exactly what BitChord's own 6-cell input keeps when someone types an
  8-char Metrolist code. BitChord's normalization (uppercase + `O/I/L→0/1`)
  applies at every entry point; a 6-char input resolves to the live room by
  unique prefix, and room creation rejects candidates whose 6-char alias
  collides with a live room. `GET /api/parties/{code}/preview` and every
  `party` payload expose the full canonical code as `fullCode` so a
  Metrolist user can join a room created from BitChord.
  **Field finding (2026-12): cross-app joining works in exactly one
  direction — a Metrolist room joins fine from BitChord (its 6-cell input
  keeps the first 6 chars of an 8-char code, which is the alias), but a
  BitChord-created room cannot be typed into Metrolist, whose client
  hard-requires 8 chars. The `fullCode` bridge-side workaround (join via
  preview payload) only helps once a Metrolist user already sees it. A
  clean fix needs a BitChord-side change: either widen its input to 8
  cells / accept 8-char codes, or have it display the `fullCode` from the
  welcome/party payload so it can be shared onward — that is proposal
  `bitChord-8-digit-compat` for the upstream repo (see
  `docs/upstream-bitchord-8-digits.md`).
- **Sync fixes (field-tested 2026-12)**: the BitChord `state` heartbeat now
  reports the *live* position anchored to the frame's own `serverMs`
  (previously it re-sent the stale pair from the last action, and the
  client's `want = positionMs + (serverNow - anchorMs)` walked the
  playhead backwards audibly every 5 s); `queueIndex` is now the real
  index of the current track in the queue (was always −1); `next` /
  `previous` implement the Go backend's `Step(±1)` (were silent no-ops);
  and control permissions follow the Go `MayControl` rule — a guest acts
  with its own identity and the host's `hostOnlyControl` flag is the only
  lock (previously guest actions were re-routed through the host socket,
  which also died silently when the host was disconnected, leaving guests
  unsynchronized without any error).
- **Unified sessions/tokens**: BitChord Bearer tokens are the core's session
  tokens; they persist in `redb` with the rest of the state and work for both
  reconnect (Metrolist) and rejoin (BitChord).
- **User-Agent policy**: unchanged format (`ua_policy.json`); BitChord/okhttp
  UAs pass under the default (`allow`) policy.

## Endpoints

| Method & path | Purpose |
| --- | --- |
| `GET /healthz` | `{"ok":true,"serverMs":…}` liveness + clock |
| `GET /api/time` | `{"serverMs":…}` clock offset probe |
| `POST /api/parties` | create room + join as host → `{code, token, you, party}` |
| `POST /api/parties/{code}/join` | join member → `{code, token, you, party}` |
| `POST /api/parties/{code}/leave` | clean leave (Bearer) → `{"ok":true}` |
| `GET /api/parties/{code}` | full party snapshot (Bearer member) |
| `GET /api/parties/{code}/preview` | public preview (no auth) |
| `GET /ws/parties/{code}` | BitChord JSON WebSocket (Bearer or subprotocol) |
| `GET /ws` | Metrolist Protobuf+gzip WebSocket (also served on `/ws/` and `/`) |
| `GET /` | service-info JSON for browsers; root WebSocket alias above |
| `GET /health`, `GET /uas` | metroserver originals (liveness, UA stats with admin token) |

## Test suite

`cargo test` — **184 tests, all green** (suite snapshot):

| Suite | Tests | Covers |
| --- | --- | --- |
| `store_tests` | 42 | redb persistence, migrations, legacy formats |
| `parity_protocol` | 15 | wire codec parity (gzip envelopes, protobuf fields) |
| `parity_rooms_playback` | 29 | room/playback semantics parity |
| `parity_lifecycle_sync` | 29 | reconnects, failover, cleanup, code formats |
| `server_smoke` | 24 | end-to-end Metrolist WS flows incl. `/`, `/ws/` handshake aliases |
| `bridge_integration` | 8 | REST lifecycle, auth, shared-room sync both ways, 6↔8 code alias, stale-token WS reconnect |
| `bitchord_native_controls` | 5 | welcome, setMaxMembers/roomLimits, kick, autoplay |
| in-crate unit tests | 29 | codes, wire, models |

CI runs `fmt --check`, `clippy` (zero warnings) and the full suite on every
push (see [ci.yml](.github/workflows/ci.yml)).

## Run

```bash
# Requirements: Rust 1.100 (rust-toolchain.toml pins it) and protoc.
# If protoc is not in PATH: export PROTOC=/path/to/protoc
cargo run --release                       # PORT=8080 by default
PORT=9001 DATABASE_FILE=/data/db.redb UA_POLICY_FILE=ua_policy.json ./metrolist-bridge
```

Static musl binary:

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
# → target/x86_64-unknown-linux-musl/release/metrolist-bridge (static-pie)
```

Environment variables: `PORT` (Render/Railway inject it automatically),
`DATABASE_FILE` (keep it on a persistent disk for reconnects to survive
restarts), `UA_POLICY_FILE`, `UA_ADMIN_TOKEN`, `TRUSTED_PROXY_CIDRS` (set it
to your platform's proxy ranges so per-IP limits count real clients).

## Deployment (Render / Railway / VPS)

The server is a single static binary speaking plain HTTP/WS on `PORT` — no
TLS termination of its own, so put it behind the platform's proxy (all three
providers terminate TLS and forward HTTP + WebSocket automatically).

**Docker** (also works on Railway's "Deploy from repo" and Render's Docker
environment, `./Dockerfile`):

```bash
docker build -t metrolist-bridge .
docker run -p 8080:8080 -v mb-data:/data metrolist-bridge
```

- **Render**: New → Web Service → connect repo `Lenoxlkz/metrolist-bridge`
  → environment Docker → port `8080` (Render sets `PORT`; the health check
  path is `/healthz`). Add a persistent disk mounted at `/data` and set
  `DATABASE_FILE=/data/metroserver.db`.
- **Railway**: New Project → Deploy from GitHub repo → the `railway.json`
  runs `cargo build --release` and starts the binary; set
  `DATABASE_FILE=/data/metroserver.db` and attach a volume at `/data`.
- **VPS**: copy the musl binary, `deploy/vps/metrolist-bridge.service`
  is a drop-in systemd unit (`ExecStart=/opt/metrolist-bridge/metrolist-bridge`
  with `Environment=PORT=8080 DATABASE_FILE=/opt/metrolist-bridge/data/metroserver.db`).

## Deploy troubleshooting

- **`error[E0463]: can't find crate for core / std`** during the Docker
  build: two stacked causes. (1) The `rust:1.100` image ships **without**
  the musl target. (2) `rustup target add` must run **after** `COPY . .`:
  the repo pins toolchain `1.100.0` exactly (`rust-toolchain.toml`), so
  rustup auto-installs that toolchain when the source lands — without the
  musl target unless it was added to *that* toolchain. The repo's
  `Dockerfile` does both (installs `musl-tools` + `protobuf-compiler`, then
  `rustup target add x86_64-unknown-linux-musl` after the copy, right before
  the build).
- **Container reported unhealthy on Render**: the health check uses
  `http://127.0.0.1:${PORT}/healthz` with the runtime `PORT` injected by the
  platform; a port hardcoded to 8080 goes stale when Render assigns a
  different port. The CI "docker" job builds the image and smoke-tests
  `/healthz` under an injected `PORT` on every push, so a broken Dockerfile
  fails in GitHub Actions before reaching Render.
- Docker sanity check locally: `docker build -t mb . && docker run -p 18080:18080 -e PORT=18080 mb`,
  then `curl http://127.0.0.1:18080/healthz`.

## Client setup

Each app expects the server URL in its own scheme — set it in the app's
"custom server" setting exactly as follows:

- **Metrolist** → server URL must start with **`wss://`** when pointing at a
  public server (Render, Railway or a VPS behind HTTPS); use `ws://` only on
  a local network.
  Example: `wss://your-server.onrender.com`
  The app takes the URL **literally** — it does not append any path, and its
  URL policy only accepts `wss://` for public hosts. Both `wss://host` and
  `wss://host/ws` work: the bridge serves the protobuf WebSocket on `/ws`,
  `/ws/` and `/` (root, when the request is a WebSocket upgrade). A URL
  without `wss://` is rejected by the app itself (and a plain `ws://` URL to
  an HTTPS host fails the handshake).
- **BitChord** → the server URL is simply the one Render, Railway or the
  VPS assigns you.
  Example: `https://your-server.onrender.com`
  The app builds its own paths (`/healthz`, `/api/*`, `/ws/parties/*`) from
  that base — all served by this instance.

Quick check in a browser: `https://<your-server>/` returns a service-info
JSON listing both protocols' endpoints.

## Beta-status notes

**Field-tested on real devices** over a public deployment: stable, fluid
connections from both apps into shared rooms on a single instance, with the
root-alias fix verified against the shipped app sources. Two critical
findings from that field testing are now fixed and covered by tests:
(1) the room-code length mismatch — Metrolist joins with exactly 8 chars,
BitChord with exactly 6 — solved with canonical 8-char codes plus the
6-char prefix alias (see Architecture); (2) BitChord's reconnect loop
retried the WebSocket forever with the old bearer token while the bridge
answered 401 *before* the upgrade — the client only exits "Reconnecting…"
on a JSON `error`/`bye` frame — so the WS upgrade now accepts a session
token inside the 15-minute grace window and completes the core `reconnect`
(welcome frame included), or sends `error bad_token` and closes when the
session really is gone. Remaining beta checklist: reconnect after airplane-mode (Metrolist), rejoin with a stale
token (BitChord), shared-room playback drift over a few minutes, and host
failover. Tuning knobs live in `src/config.rs` (timeouts, limits) and the
heartbeat interval in `src/bitchord_api.rs` (`BC_HEARTBEAT_INTERVAL`, 5 s,
matching the Go backend).

## Fork changelog vs. metroserver

| File | Change |
| --- | --- |
| `src/codes.rs` | **new** — canonical 8-char codes + 6-char BitChord alias (prefix resolve), normalization |
| `src/bitchord.rs` | **new** — JSON wire models (exact BitChord camelCase) |
| `src/bitchord_api.rs` | **new** — REST endpoints, WS JSON loop, native controls, heartbeat, membership translation |
| `src/http.rs` | new routes (`/healthz`, `/api/*`, `/ws/parties/*`), root `/` + `/ws/` WebSocket aliases, service-info JSON, conditional subprotocol echo |
| `src/bitchord_api.rs` (reconnect) | WS upgrade accepts stale session tokens within the 15-min grace and completes the core `reconnect`; JSON `error bad_token` + close when expired |
| `src/server.rs` | `RoomInner.bc` extension; `generate_room_code()` delegates to `codes` |
| `src/rooms.rs` | unified code normalization on join; effective member limit |
| `src/client.rs` | `is_bitchord` flag + JSON translation hook in `broadcast_with` |
| `src/lifecycle.rs` | 5th background worker: 5-second `state` heartbeat |
| `src/websocket.rs` | `parse_header`/`unmask`/`Header` made `pub(crate)` |
| `tests/bridge_integration.rs`, `tests/bitchord_native_controls.rs` | **new** — hybrid integration suites |
| `Dockerfile`, `railway.json`, `deploy/vps/*.service`, `.github/workflows/ci.yml` | **new** — deployment & CI |

[MetrolistGroup/metroserver]: https://github.com/MetrolistGroup/metroserver
[kushagrasinghx/BitChord]: https://github.com/kushagrasinghx/BitChord

---

# Documentación en español

**Servidor híbrido y unificado en Rust para escuchar música sincronizada
entre las apps móviles Metrolist y BitChord** en una misma instancia y un
único puerto, con salas compartidas entre ambas plataformas y **sin
modificar los clientes** (ambas apps permiten configurar una URL de
servidor personalizada). Basado en un fork de
[metroserver], añadiendo el protocolo REST + WebSocket/JSON de BitChord junto
al original WebSocket/Protobuf+gzip.

## Arquitectura (resumen)

- **Un listener TCP** (hyper 1.x + despachador manual de metroserver) con
  **dos adaptadores** sobre el mismo núcleo de salas (`Server`/`Room`/
  `RoomState`): Metrolist (binario Protobuf+gzip en `/ws`, con alias en
  `/ws/` y `/` para URLs sin camino) y BitChord
  (REST + WS JSON en `/ws/parties/{code}` con `Authorization: Bearer`).
- **Traducción bidireccional**: cada mutación se difunde en el formato
  nativo de cada socket. Controles nativos BitChord (`setMaxMembers`,
  `roomLimits`, `setAutoplay`, `kick`) mutan la extensión de sala con la
  misma disciplina de bloqueo del núcleo.
- **Un código canónico por sala, una cara por app**: Metrolist exige
  exactamente 8 caracteres alfanuméricos para unirse; BitChord exactamente
  6. El puente genera **códigos canónicos de 8** y publica a BitChord el
  **alias de 6 = primeros 6 caracteres** — justo lo que conserva el input
  de 6 celdas de BitChord al teclear un código de 8 de Metrolist. La
  normalización BitChord (mayúsculas + `O/I/L→0/1`) aplica en todos los
  puntos de entrada; un alias de 6 resuelve la sala viva por prefijo único
  y la creación rechaza candidatos con alias repetido. El preview y todo
  payload `party` exponen el canónico completo como `fullCode` para que un
  usuario de Metrolist entre a una sala creada desde BitChord.
  **Hallazgo de campo (2026-12): la interoperabilidad es unidireccional** —
  una sala de Metrolist se une bien desde BitChord (su input de 6 celdas
  conserva los primeros 6 caracteres de un código de 8, que es el alias),
  pero una sala creada desde BitChord no se puede teclear en Metrolist,
  cuyo cliente exige 8 caracteres obligatoriamente. El apaño del
  `fullCode` (unirse vía preview) solo sirve si el usuario de Metrolist ya
  lo ve. Un fix limpio requiere un cambio del lado de BitChord: ampliar su
  input a 8 celdas / aceptar códigos de 8, o mostrar el `fullCode` del
  payload `welcome`/`party` para poder compartirlo — es la propuesta
  `bitChord-8-digit-compat` para el repo upstream (ver
  `docs/upstream-bitchord-8-digits.md`).
- **Sesiones unificadas**: los tokens Bearer de BitChord son los tokens de
  sesión del núcleo, persistidos en `redb` (válidos para reconnect y rejoin).
- **Heartbeat `state` cada 5 s** a los sockets BitChord (paridad con el
  backend Go original).
- **Fixes de sincronización (probados en campo, 2026-12)**: el heartbeat
  `state` ahora reporta la posición *viva* anclada al `serverMs` del propio
  frame (antes reenviaba el par obsoleto del último action y el cliente,
  con `want = positionMs + (serverNow - anchorMs)`, retrocedía el playhead
  de forma audible cada 5 s); `queueIndex` es el índice real de la pista
  actual en la cola (antes siempre −1); `next`/`previous` implementan el
  `Step(±1)` del backend Go (eran no-ops silenciosos); y los permisos de
  control siguen la regla `MayControl` del Go — un invitado actúa con su
  propia identidad y el `hostOnlyControl` del anfitrión es el único
  candado (antes las acciones de invitados se re-enrutaban por el socket
  del host, que además moría en silencio si el host estaba desconectado,
  dejando a los invitados desincronizados sin error alguno).

## Suite de pruebas

`cargo test` — **184 tests en verde**: 42 de persistencia, 15 de códec,
29+29 de paridad de salas/ciclo de vida, 24 de humo end-to-end Metrolist
(incluye el handshake por `/`, `/ws/` y `/ws`), 5 de integración híbrida
(REST+auth+sala compartida) y 5 de controles nativos BitChord. La CI de
GitHub Actions ejecuta `fmt --check`, `clippy` (cero avisos) y la suite
completa en cada push.

## Ejecución y despliegue

```bash
cargo run --release                      # PORT=8080 por defecto
PORT=9001 DATABASE_FILE=/data/db.redb ./metrolist-bridge
cargo build --release --target x86_64-unknown-linux-musl   # binario estático
docker build -t metrolist-bridge . && docker run -p 8080:8080 -v mb-data:/data metrolist-bridge
```

- **Render**: Web Service → repo → entorno Docker → puerto 8080, disco
  persistente en `/data`, `DATABASE_FILE=/data/metroserver.db`, health check
  `/healthz`.
- **Railway**: Deploy from repo (`railway.json` compila y arranca), volumen
  en `/data` y la misma variable `DATABASE_FILE`.
- **VPS**: binario musl + `deploy/vps/metrolist-bridge.service` (systemd).

Clientes: ver **Configuración de clientes** al final — Metrolist usa
`wss://<servidor>` y BitChord `https://<servidor>`.

## Estado beta

**Probado en campo con dispositivos reales** sobre un despliegue público:
conexiones estables y fluidas desde ambas apps en salas compartidas sobre
una misma instancia. Dos hallazgos críticos de esas pruebas ya están
corregidos y cubiertos por tests: (1) la incompatibilidad de longitud de
código — Metrolist entra con 8 caracteres exactos, BitChord con 6 —
resuelta con canónico de 8 + alias de 6 por prefijo (ver Arquitectura);
(2) el bucle de reconexión de BitChord reintentaba el WebSocket para
siempre con el token viejo mientras el puente contestaba 401 *antes* del
upgrade — el cliente solo sale de «Reconectando…» con un frame JSON
`error`/`bye` — así que el upgrade ahora acepta un token de sesión dentro
de la gracia de 15 min y completa el `reconnect` del núcleo (con
`welcome`), o envía `error bad_token` y cierra si la sesión ya murió.
Pendiente del programa beta: reconexión tras modo avión, rejoin
con token caducado, deriva de reproducción en salas compartidas largas y
failover de host. Los puntos de ajuste están en `src/config.rs`
(límites y timeouts) y en `BC_HEARTBEAT_INTERVAL` (5 s, paridad con Go).

## Cambios del fork frente a metroserver

`src/codes.rs`, `src/bitchord.rs`, `src/bitchord_api.rs` (nuevos: códigos
compartidos, modelos JSON y adaptador REST+WS con controles nativos y
heartbeat); rutas nuevas en `src/http.rs` — incluido el **alias de raíz `/`
para el WebSocket de Metrolist** (la app usa la URL literal y una URL sin
camino hacía fallar el handshake con 404; `/` y `/ws/` ahora comparten
handler con `/ws`) y el JSON de info en `GET /`; `RoomInner.bc` + códigos
unificados en `server.rs`/`rooms.rs`; flag `is_bitchord` + gancho de
traducción en `client.rs`; quinto worker de heartbeat en `lifecycle.rs`;
suites de tests híbridos nuevas; `Dockerfile`, `railway.json`, unidad
systemd y CI de GitHub Actions. El detalle completo está arriba en la tabla
en inglés y en `docs/technical-proposal.md` (decisiones + tabla de mapeo
Protobuf↔JSON).

## Configuración de clientes

Cada app espera la URL del servidor con su propio esquema — ponla en el
ajuste "servidor personalizado" de cada app exactamente así:

- **Metrolist** → la URL del servidor debe empezar con **`wss://`** al
  apuntar a un servidor público (Render, Railway o un VPS con HTTPS);
  `ws://` solo para red local.
  Ejemplo: `wss://tu-servidor.onrender.com`
  La app usa la URL **literal** — no añade ningún camino, y su política de
  URLs solo acepta `wss://` para hosts públicos. Funcionan igual
  `wss://host` y `wss://host/ws`: el bridge sirve el WebSocket protobuf en
  `/ws`, `/ws/` y `/` (raíz, cuando la petición es un upgrade WebSocket).
  Una URL sin `wss://` la rechaza la propia app.
- **BitChord** → la URL del servidor se sirve directamente con la URL que
  le asigna Render, Railway o el VPS.
  Ejemplo: `https://tu-servidor.onrender.com`
  La app construye sus propios caminos (`/healthz`, `/api/*`,
  `/ws/parties/*`) desde esa base — todos servidos por esta instancia.

Verificación rápida en el navegador: `https://<tu-servidor>/` devuelve un
JSON de info del servicio con los endpoints de ambos protocolos.

[metroserver]: https://github.com/MetrolistGroup/metroserver
