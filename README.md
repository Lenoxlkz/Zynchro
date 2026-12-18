# metrolist-bridge

[![CI](https://github.com/Lenoxlkz/metrolist-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/Lenoxlkz/metrolist-bridge/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-176%20passed-brightgreen)](#test-suite)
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
  - **Metrolist**: `/ws`, binary Protobuf (`metroproto`) with gzip envelopes.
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
- **Unified room codes**: 6 characters from
  `1234567890QWERTYUPASDFGHJKZXCVBNM` (no `O`, `I`, `L`); BitChord's
  normalization (uppercase + `O/I/L→0/1`) applies at every entry point of
  both protocols, so a room created in Metrolist opens in BitChord and vice
  versa.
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
| `GET /ws` | Metrolist Protobuf+gzip WebSocket |
| `GET /health`, `GET /uas` | metroserver originals (liveness, UA stats with admin token) |

## Test suite

`cargo test` — **176 tests, all green** (suite snapshot):

| Suite | Tests | Covers |
| --- | --- | --- |
| `store_tests` | 42 | redb persistence, migrations, legacy formats |
| `parity_protocol` | 15 | wire codec parity (gzip envelopes, protobuf fields) |
| `parity_rooms_playback` | 29 | room/playback semantics parity |
| `parity_lifecycle_sync` | 29 | reconnects, failover, cleanup, code formats |
| `server_smoke` | 22 | end-to-end Metrolist WS flows |
| `bridge_integration` | 5 | REST lifecycle, auth, shared-room sync both ways |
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

- **Metrolist** → server URL: `http://<host>:<port>` (or the HTTPS domain in
  front of it). The app connects to the URL **literally** — it does not append
  any path. Both `wss://host` and `wss://host/ws` work: the bridge serves the
  protobuf WebSocket on `/ws`, `/ws/` and `/` (root, when the request is a
  WebSocket upgrade).
- **BitChord** → server URL: same `http://<host>:<port>`. The app expects
  `/healthz`, `/api/*`, and `/ws/parties/*` — all served by this instance.

## Beta-status notes

Field-verified against both clients' sources; the beta program should
validate on real devices: reconnect after airplane-mode (Metrolist), rejoin
with a stale token (BitChord), shared-room playback drift over a few
minutes, and host failover. Tuning knobs live in `src/config.rs` (timeouts,
limits) and the heartbeat interval in `src/bitchord_api.rs`
(`BC_HEARTBEAT_INTERVAL`, 5 s, matching the Go backend).

## Fork changelog vs. metroserver

| File | Change |
| --- | --- |
| `src/codes.rs` | **new** — shared code alphabet/length/normalization |
| `src/bitchord.rs` | **new** — JSON wire models (exact BitChord camelCase) |
| `src/bitchord_api.rs` | **new** — REST endpoints, WS JSON loop, native controls, heartbeat, membership translation |
| `src/http.rs` | new routes (`/healthz`, `/api/*`, `/ws/parties/*`), conditional subprotocol echo |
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
  `RoomState`): Metrolist (binario Protobuf+gzip en `/ws`) y BitChord
  (REST + WS JSON en `/ws/parties/{code}` con `Authorization: Bearer`).
- **Traducción bidireccional**: cada mutación se difunde en el formato
  nativo de cada socket. Controles nativos BitChord (`setMaxMembers`,
  `roomLimits`, `setAutoplay`, `kick`) mutan la extensión de sala con la
  misma disciplina de bloqueo del núcleo.
- **Códigos de sala unificados**: 6 caracteres del alfabeto sin `O/I/L`,
  normalización BitChord en todos los puntos de entrada (una sala creada en
  Metrolist se abre en BitChord y viceversa).
- **Sesiones unificadas**: los tokens Bearer de BitChord son los tokens de
  sesión del núcleo, persistidos en `redb` (válidos para reconnect y rejoin).
- **Heartbeat `state` cada 5 s** a los sockets BitChord (paridad con el
  backend Go original).

## Suite de pruebas

`cargo test` — **176 tests en verde**: 42 de persistencia, 15 de códec,
29+29 de paridad de salas/ciclo de vida, 22 de humo end-to-end Metrolist,
5 de integración híbrida (REST+auth+sala compartida) y 5 de controles
nativos BitChord. La CI de GitHub Actions ejecuta `fmt --check`, `clippy`
(cero avisos) y la suite completa en cada push.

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

Clientes: **Metrolist** → URL `http://<host>:<port>`; **BitChord** → la
misma URL (consume `/healthz`, `/api/*` y `/ws/parties/*` de esta instancia).

## Estado beta

Validado a nivel de campo contra el código de ambos clientes; el programa
beta debe confirmar en dispositivos reales: reconexión tras modo avión,
rejoin con token caducado, deriva de reproducción en salas compartidas
largas y failover de host. Los puntos de ajuste están en `src/config.rs`
(límites y timeouts) y en `BC_HEARTBEAT_INTERVAL` (5 s, paridad con Go).

## Cambios del fork frente a metroserver

`src/codes.rs`, `src/bitchord.rs`, `src/bitchord_api.rs` (nuevos: códigos
compartidos, modelos JSON y adaptador REST+WS con controles nativos y
heartbeat); rutas nuevas en `src/http.rs`; `RoomInner.bc` + códigos
unificados en `server.rs`/`rooms.rs`; flag `is_bitchord` + gancho de
traducción en `client.rs`; quinto worker de heartbeat en `lifecycle.rs`;
suites de tests híbridos nuevas; `Dockerfile`, `railway.json`, unidad
systemd y CI de GitHub Actions. El detalle completo está arriba en la tabla
en inglés y en `docs/technical-proposal.md` (decisiones + tabla de mapeo
Protobuf↔JSON).

[metroserver]: https://github.com/MetrolistGroup/metroserver
