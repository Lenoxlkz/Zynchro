# Metro-Bitch

[![CI](https://github.com/Lenoxlkz/Metro-Bitch/actions/workflows/ci.yml/badge.svg)](https://github.com/Lenoxlkz/Metro-Bitch/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-199%20passed-brightgreen)](#test-suite)
[![Rust](https://img.shields.io/badge/rust-1.100-orange)](./rust-toolchain.toml)
[![Deploy](https://img.shields.io/badge/deploy-Docker%20%7C%20Render%20%7C%20Railway%20%7C%20VPS-informational)](#deployment-render--railway--vps)
[![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](./LICENSE)

**Metro-Bitch** conecta Metrolist y BitChord en salas de música compartidas.
Consulta la [página del proyecto](https://lenoxlkz.github.io/Metro-Bitch/).

**Metro-Bitch** connects Metrolist and BitChord in shared music rooms.
Visit the [project page](https://lenoxlkz.github.io/Metro-Bitch/).

### Páginas por idioma / Language pages

- **Español:** https://lenoxlkz.github.io/Metro-Bitch/es/
- **English:** https://lenoxlkz.github.io/Metro-Bitch/en/
- **Português:** https://lenoxlkz.github.io/Metro-Bitch/pt/
- **Bahasa Indonesia:** https://lenoxlkz.github.io/Metro-Bitch/id/
- **日本語:** https://lenoxlkz.github.io/Metro-Bitch/ja/
- **中文（简体）:** https://lenoxlkz.github.io/Metro-Bitch/zh-Hans/
- **中文（繁體）:** https://lenoxlkz.github.io/Metro-Bitch/zh-Hant/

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
- [License / Licencia](#license--licencia)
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
- **Round-2 field fixes (2026-12)**: `setHostOnlyControl` (the exact frame
  the BitChord UI's "Only I control the music" toggle sends) is a native
  host-only control that flips the flag and broadcasts `members` — it used
  to bounce as `Unknown action`; and a track change published with
  `isPlaying:true` (song end / next / previous) now chains a follow-up
  `PLAY` at the frame's position, because the Metrolist core always
  pauses on `change_track` — without it playback stopped at the end of
  every song and required a manual play (the Go `Step(±1)` sets
  `isPlaying=true` for the same reason).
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
| `GET /l2g/health`, `POST /l2g/rooms`, `GET /l2g/rooms/{code}` | Mochy «listen 2gather» REST (health/crear/info) |
| `GET /l2g/rooms/{code}/ws` | Mochy l2g JSON WebSocket (auth en el `hello`: hostKey/memberId/password) |
| `GET /health`, `GET /uas` | metroserver originals (liveness, UA stats with admin token) |

## Test suite

`cargo test` — **199 tests, all green** (suite snapshot):

| Suite | Tests | Covers |
| --- | --- | --- |
| `store_tests` | 22 | redb persistence, migrations, legacy formats |
| `parity_protocol` | 15 | wire codec parity (gzip envelopes, protobuf fields) |
| `parity_rooms_playback` | 30 | room/playback semantics parity incl. queue `Step(±1)` skips |
| `parity_lifecycle_sync` | 29 | reconnects, failover, cleanup, code formats |
| `server_smoke` | 30 | end-to-end Metrolist WS flows incl. `/`, `/ws/` handshake aliases |
| `bridge_integration` | 12 | REST lifecycle, auth, shared-room sync both ways, 6↔8 code alias, stale-token WS reconnect, guest BitChord actions → suggestions with a Metrolist host, manual host approval/rejection of pending joins and duplicate-free rejoin with the same userId (round 3) |
| `mochy_integration` | 7 | Mochy l2g v1: `/l2g/health`, room creation/info (código de dígitos y `socket` como URL absoluta), hello (hostKey/memberId/spectate) → welcome, suggestions, host play → native sync, Metrolist guest sharing the l2g room, the «00» padded-code trick, and the round-7 fix (nombre real del host, avatar/handle, `thumb`/`album`, barrera load→ready→start). Round 8: reanudación sin `load`, `start` sin anticipo en sala de solo anfitrión, relay de `next` (precacheo de la siguiente pista) y pausa que cancela la barrera |
| `bitchord_native_controls` | 7 | welcome, setMaxMembers/roomLimits, kick, autoplay, setHostOnlyControl + lock, setTrack+isPlaying auto-play |
| in-crate unit tests | 45 | codes, wire, models |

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

- **Render**: New → Web Service → deploy from a Git repository → paste
  `https://github.com/Lenoxlkz/Metro-Bitch.git` and connect it. Select the
  Docker environment so Render builds the repository's `Dockerfile`; use port
  `8080` (Render sets `PORT`; the health check path is `/healthz`). Add a
  persistent disk mounted at `/data` and set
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
root-alias fix verified against the shipped app sources. Critical findings
from field testing are fixed and covered by tests:
(1) the room-code length mismatch — Metrolist joins with exactly 8 chars,
BitChord with exactly 6 — solved with canonical 8-char codes plus the
6-char prefix alias (see Architecture);
(2) BitChord's reconnect loop retried the WebSocket forever with the old
bearer token while the bridge answered 401 *before* the upgrade — the
client only exits "Reconnecting…" on a JSON `error`/`bye` frame — so the
WS upgrade now accepts a session token inside the 15-minute grace window
and completes the core `reconnect` (welcome frame included), or sends
`error bad_token` and closes when the session really is gone;
(3) the 5-second heartbeat sent a stale position/anchor pair, which the
BitChord client turned into an audible backwards playhead jump every 5 s
(see Architecture: sync fixes);
(4) the BitChord toggle "Only I control the music" sends
`setHostOnlyControl`+`enabled` — an action the bridge did not implement
(the UI showed `Unknown action: setHostOnlyControl`); it is now a native
host-only control that flips `hostOnlyControl` and broadcasts `members`,
exactly like the Go backend;
(5) playback stopped at the end of every song: BitChord publishes the
advance as `setTrack` with `isPlaying:true`, while the Metrolist core
always pauses on a track change — the adapter now chains a follow-up
`PLAY` with the frame's position so shared rooms keep playing (and
`next`/`previous` with `isPlaying:true` resume too, matching the Go
`Step(±1)` which sets `isPlaying=true`).

Round 3 of field testing — cross-protocol collaboration. Three reports
from live testing, all root-caused in the shipped app sources and fixed:
(6) a flood of `stale_track` warnings in the host Metrolist app's log,
one every ~3 s: the host's own publication loop re-sends `PLAY` with its
local trackId every position bucket; when a BitChord guest's `setTrack`
changed the core's track, the Metrolist host app **cannot** adopt a
third-party track change (its `handlePlaybackAction` only applies
`CHANGE_TRACK` as a *guest*, per upstream), so its trackId diverged
forever and the core rejected every periodic `PLAY`. Fix: with a
Metrolist host, a guest BitChord's `setTrack`/`next`/`previous`/`queueAdd`
no longer mutate the shared state — they are delivered to the host as a
**suggestion** (`suggestion_received`), restoring the Metrolist
invariant "only the host changes the track" (the Go backend has the same
invariant: guests cannot set the track). The host's "auto-approve
suggestions" toggle then approves them automatically, or the host
decides from the banner. (7) The Metrolist host settings "auto-approve
join requests", "auto-approve song suggestions" and "sync host volume"
are client-side in the host app — they work over this bridge unchanged;
the join-request and suggestion notifications are delivered to the host
exactly as the upstream protocol defines (verified against the app's own
`handleJoinRequest`/`handleSuggestion`). (8) `setHostOnlyControl` from a
non-host is rejected as `host_only`/`not_host`, and with the flag on the
core blocks guest playback actions from **both** protocols
(`MayControl` = `!hostOnlyControl || isHost`, matching the Go
`ControlActions` gating).

**Field-verified checklist (two rounds of on-device testing by the
maintainer):** room security after host leave/room close (rejoin with an
expired/revoked token rejected — the room stops existing), reconnect
after airplane-mode, the 15-minute rejoin window, fluid playback with no
audible heartbeat (previously a "heartbeat" click every 5 s), and
`setHostOnlyControl` locking/unlocking guest controls. The cross-app
code-length finding is documented in
`docs/upstream-bitchord-8-digits.md`. Remaining to watch on-device:
host failover (host drops mid-party — the core reassigns and announces
the new host in `members`), and multi-minute drift in shared rooms (the
client measures it via `pong`; none reported so far after the heartbeat
fix). Tuning knobs live in `src/config.rs` (timeouts, limits) and the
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
- **Fixes de la segunda ronda de campo (2026-12)**:
  `setHostOnlyControl` — el frame exacto que envía el toggle de BitChord
  «Solo yo controlo la música» — pasa a ser un control nativo host-only
  que voltea el flag y difunde `members` (antes rebotaba con
  `Unknown action`); y un cambio de pista publicado con `isPlaying:true`
  (fin de canción / next / previous) encadena ahora un `PLAY` de
  seguimiento con la posición del frame, porque el núcleo Metrolist
  siempre pausa en `change_track` — sin él la reproducción paraba al
  final de cada canción y exigía un play manual (el `Step(±1)` del Go
  fija `isPlaying=true` por la misma razón).

## Suite de pruebas

`cargo test` — **199 tests en verde**: 22 de persistencia, 15 de códec,
30+29 de paridad de salas/ciclo de vida, 30 de humo end-to-end Metrolist
(incluye el handshake por `/`, `/ws/` y `/ws`), 12 de integración híbrida
(REST+auth+sala compartida, sugerencias cross-protocol y aprobación
manual de joins del anfitrión Metrolist), 7 de controles
nativos BitChord, 45 de unidad internas y 4 del protocolo Mochy l2g
(health/creación/hello/sugerencias/invitado Metrolist compartiendo sala
y el truco «00» de códigos)
(`setHostOnlyControl` con bloqueo de invitado y `setTrack`+`isPlaying`
con auto-play). La CI de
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
una misma instancia. Los hallazgos críticos de esas pruebas están
corregidos y cubiertos por tests: (1) la incompatibilidad de longitud de
código — Metrolist entra con 8 caracteres exactos, BitChord con 6 —
resuelta con canónico de 8 + alias de 6 por prefijo (ver Arquitectura);
(2) el bucle de reconexión de BitChord reintentaba el WebSocket para
siempre con el token viejo mientras el puente contestaba 401 *antes* del
upgrade — el cliente solo sale de «Reconectando…» con un frame JSON
`error`/`bye` — así que el upgrade ahora acepta un token de sesión dentro
de la gracia de 15 min y completa el `reconnect` del núcleo (con
`welcome`), o envía `error bad_token` y cierra si la sesión ya murió;
(3) el heartbeat de 5 s enviaba el par posición/ancla obsoleto y el
cliente lo convertía en un salto audible del playhead hacia atrás cada
5 s (ver Arquitectura: fixes de sincronización);
(4) el toggle de BitChord «Solo yo controlo la música» envía
`setHostOnlyControl`+`enabled` — una acción que el puente no tenía (la UI
mostraba `Unknown action: setHostOnlyControl`); ahora es un control
nativo host-only que voltea `hostOnlyControl` y difunde `members`, igual
que el backend Go;
(5) la música paraba al final de cada canción: BitChord publica el
avance como `setTrack` con `isPlaying:true`, mientras que el núcleo
Metrolist siempre pausa en un cambio de pista — el adaptador ahora
encadena un `PLAY` de seguimiento con la posición del frame para que las
salas compartidas sigan sonando (y `next`/`previous` con `isPlaying:true`
también reanudan, igual que el `Step(±1)` del Go, que fija
`isPlaying=true`).

**Ronda 3 de pruebas en campo — colaboración entre protocolos.** Tres
reportes de pruebas reales, todos con causa raíz localizada en el código
de las apps y corregidos:
(6) un aluvión de avisos `stale_track` en el log de la app anfitriona
Metrolist, uno cada ~3 s: el bucle de publicación del anfitrión reenvía
`PLAY` con su trackId local cada bucket de posición; cuando el
`setTrack` de un invitado BitChord cambiaba la pista del núcleo, la app
anfitriona Metrolist **no puede** adoptar un cambio de pista de terceros
(su `handlePlaybackAction` solo aplica el `CHANGE_TRACK` siendo
*invitada*, como el upstream), así que su trackId divergía para siempre
y el núcleo rechazaba cada `PLAY` periódico. Corrección: con anfitrión
Metrolist, el `setTrack`/`next`/`previous`/`queueAdd` de un invitado
BitChord ya no muta el estado compartido — se entrega al anfitrión como
**sugerencia** (`suggestion_received`), restaurando el invariante de
Metrolist «solo el anfitrión cambia la pista» (el backend Go tiene el
mismo invariante: los invitados no pueden fijar la pista). El toggle del
anfitrión «aprobar sugerencias automáticamente» las aprueba solo, o el
anfitrión decide desde el banner.
(7) los ajustes del anfitrión Metrolist «aprobar automáticamente
solicitudes de unión», «aprobar automáticamente sugerencias» y
«sincronizar el volumen del anfitrión» son client-side en la app
anfitriona — funcionan sobre este puente sin cambios; las notificaciones
de solicitud de unión y de sugerencia se entregan al anfitrión
exactamente como define el protocolo upstream (verificado contra el
`handleJoinRequest`/`handleSuggestion` propios de la app).
**Corrección de campo (ronda 4):** con el 1.1 desactivado, el `POST /join`
de un invitado BitChord quedaba auto-aprobado por el servidor (el
protocolo BitChord no tiene banner), así que el anfitrión Metrolist nunca
veía la solicitud — y su approve posterior rebotaba con «Join request not
found»; el reingreso forjaba un `user_id` nuevo y dejaba el asiento viejo
como «Desconectado» duplicado. Ahora el join con anfitrión Metrolist queda
PENDIENTE de verdad: el `POST` espera la decisión real (long-poll 15 s),
el banner del anfitrión aprueba/rechaza, el reingreso reutiliza el
`userId` del cuerpo y reemplaza el asiento muerto (sin duplicados), y
`approve_join` reactiva el asiento existente en vez de añadir otro.

**Ronda 5 — tercer protocolo: Mochy (l2g v1) y el truco «00».** Mochy
(github.com/realidkroo/Mochy-Music) saca su audio de YouTube Music y trae
su propio protocolo de salas «listen 2gather»: REST + WebSocket JSON con
`/l2g/health`, `POST /l2g/rooms` (crea y devuelve `{code, socket,
hostKey}`), `GET /l2g/rooms/{code}` (info pre-WS) y
`/l2g/rooms/{code}/ws` con frames `hello/welcome/members/state/suggest/…`
(estudiado del código fuente de su app y de `LocalRoom`, su servidor de
referencia; los fixtures del repo describen la semántica exacta). El
adaptador `mochy_api` lo monta sobre el mismo núcleo: el `hello` con
`hostKey` reclama el asiento de anfitrión (rejoin de su sesión), el
`memberId` revive un asiento caído en gracia, `spectate` entra como
espectador sin asiento, y `suggest/play/state/kick/transfer/end` se
traducen a los mensajes nativos del núcleo — de modo que una sala puede
mezclar anfitrión Mochy con invitados Metrolist y BitChord a la vez
(auto-aprobación de joins con anfitrión BitChord/Mochy, integrada al
núcleo `join_room`; con anfitrión Metrolist el banner decide igual que
con BitChord). El truco «00» de campo: para invitar de BitChord a
Metrolist, el código de 6 se comparte con «00» añadidos («Seis dígitos
funcionan en todas partes; Metrolist usa el mismo código con 00») — el
resolvedor de códigos revierte ese relleno cuando no existe sala exacta,
así que el usuario Metrolist entra tecleando esos 8 celdas.

**Ronda 6 — diagnóstico de campo: dígitos puros y URL absoluta.** La
prueba real en las tres apps reveló dos detalles que el código fuente de
Mochy confirma: (1) su input de códigos **filtra todo lo que no sea
dígito** (`CodeBoxes.kt`: `filter(Char::isDigit)`, teclado numérico) y su
servidor local genera 6 dígitos puros — así que un código con letras no se
puede ni teclear en Mochy; (2) el campo `socket` de la respuesta de
creación se pasa tal cual a `Request.Builder().url(...)` de OkHttp, y una
**ruta relativa** (`/l2g/rooms/…/ws`) revienta ahí con excepción y cierre
abrupto de la app al crear la sala. Ahora `generate_code()` emite **8
dígitos puros** (el subconjunto universal: válido en Metrolist de 8
alfanuméricos, en BitChord de 6 y en Mochy de 6 numérico — la misma sala
comparte el mismo código tal cual en las tres), el alias de 6 hereda
dígitos, y `socket` sale como **URL absoluta** derivada del `Host` de la
petición (con `x-forwarded-proto` tras un proxy de confianza). Nota de
campo del otro servidor comunitario: su `/ws` responde 200 en vez del
101 de upgrade — por eso Metrolist entra en bucle de «reconectando» con
él; los códigos numéricos no son la causa, el handshake WS sin
implementar sí.

**Ronda 7 — presentación y autoplay: nombre, carátula y barrera de
arranque.** La prueba real en Mochy reveló que la sala funcionaba pero el
anfitrión salía como «Host»/«Anfitrión», la foto y la carátula no cargaban
y el autoplay no saltaba. Tres causas, confirmadas en su código: (1) el
POST `/l2g/rooms` no lleva `name`, así que el usuario nacía «Host» y el
`RECONNECT` del núcleo restauraba ese nombre de la sesión — ahora el
`hello` reescribe el username del registro tras reclamar el asiento; (2)
el `SharedTrack` de Mochy lleva `thumb`/`album` que el adaptador no
propagaba en ninguna dirección — ahora viajan en el `play` entrante (al
`TrackInfo` del núcleo, ya sanitizado) y salen en `welcome`/`state`/
`load`; el `RoomMember` además acepta `avatar`/`handle` del hello (Mochy
solo los envía en salas locales; se guardan si llegan); (3) el autoplay
de Mochy es una **barrera de tres frames**: `load` a los invitados →
cada uno responde `ready` → el servidor emite `start` con `atServerMs` y
todos arrancan a la vez (`onStart` vale para anfitrión e invitados; sin
`start` solo suena el anfitrión local). El adaptador implementa la
barrera completa — `load` al cambiar pista, espera de los `ready`
(techo `MOCHY_BARRIER_MS` de 6 s), PLAY al núcleo con `at` = instante de
arranque y `start` común; el `state` l2g toma el `at` de la barrera para
que el cálculo de posición del cliente sea exacto. Nota: `trackOf` de
Mochy solo acepta carátulas `https://` — cualquier `thumb` que genere el
puente debe salir con ese esquema.

**Ronda 8 — la barrera, afinada.** El retraso uniforme de ~2 s visto en
pruebas reales tenía tres capas: el anticipo de arranque (700 ms, que
solo sirve cuando hay invitados a quienes avisar), el sondeo de la
espera de `ready` (120 ms) y — la mayor — la reanudación tras pausa
disparaba un `load` completo aunque la pista ya estuviera cargada en
todos. Ahora: la reanudación (`state playing:true` sin cambio de pista)
emite el `start` directamente sin `load` — es el `resume` de
`LocalRoom`; una sala de solo anfitrión arranca con anticipo 0 (no hay a
quién esperar); el sondeo baja a 50 ms para que el arranque salga en
cuanto responde el último invitado; una pausa del anfitrión cancela la
barrera en curso (un `start` tardío dejaría sonando a quien ya cargó); y
el `next` del anfitrión se retransmite a los invitados para que su
preloader caliente la siguiente pista y el salto no espere a la red (en
Mochy `onNext` es exactamente eso: precarga, no salto). Higiene: quien
deja la sala limpia su pendiente de la barrera y su avatar.

(8) `setHostOnlyControl` de un no-anfitrión se rechaza como
`host_only`/`not_host`, y con el flag activo el núcleo bloquea las
acciones de reproducción de invitados de **ambos** protocolos
(`MayControl` = `!hostOnlyControl || isHost`, igual que el gating de
`ControlActions` del Go).

**Checklist verificado en campo (dos rondas de pruebas del mantenedor
en dispositivos reales):** seguridad de sala tras salida/cierre del
anfitrión (rejoin con token caducado/revocado rechazado — la sala deja de
existir), reconexión tras modo avión, ventana de rejoin de 15 min,
reproducción fluida sin latido audible (antes un «tic» cada 5 s) y
`setHostOnlyControl` bloqueando/liberando los controles del invitado. El
hallazgo de longitud de código entre apps está documentado en
`docs/upstream-bitchord-8-digits.md`. Pendiente de observar en campo:
failover de host (anfitrión se cae a mitad de fiesta — el núcleo
reasigna y anuncia el nuevo host en `members`) y deriva en salas
compartidas de varios minutos (el cliente la mide vía `pong`; ninguna
reportada hasta ahora tras el fix del heartbeat). Los puntos de ajuste
están en `src/config.rs` (límites y timeouts) y en `BC_HEARTBEAT_INTERVAL`
(5 s, paridad con Go).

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

## License / Licencia

Metro-Bitch is licensed under the GNU General Public License v3.0 only
(GPL-3.0-only). Copyright (C) 2026 Lenoxlkz. See [LICENSE](./LICENSE) for
the complete terms.

Metro-Bitch está publicado bajo la Licencia Pública General GNU v3.0
(GPL-3.0-only). Copyright (C) 2026 Lenoxlkz. Consulta [LICENSE](./LICENSE)
para ver los términos completos.

[metroserver]: https://github.com/MetrolistGroup/metroserver
