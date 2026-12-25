# Zynchro

[![CI](https://github.com/Lenoxlkz/Zynchro/actions/workflows/ci.yml/badge.svg)](https://github.com/Lenoxlkz/Zynchro/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-199%20passed-brightgreen)](#test-suite)
[![Rust](https://img.shields.io/badge/rust-1.100-orange)](./rust-toolchain.toml)
[![Deploy](https://img.shields.io/badge/deploy-Docker%20%7C%20Render%20%7C%20Railway%20%7C%20VPS-informational)](#deployment)
[![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](./LICENSE)

**Zynchro** unites three music apps in shared listening rooms: users of
**Metrolist**, **BitChord** and **Mochy** connect to the *same instance on a
single port*, create shared rooms, and listen to synchronized music across all
three platforms transparently — **no client modifications required** (every
app lets users point at a custom server URL).

One room. One core. Three protocols. Visit the
[project page](https://lenoxlkz.github.io/Zynchro/).

| Language | URL |
| --- | --- |
| Español | https://lenoxlkz.github.io/Zynchro/es/ |
| English | https://lenoxlkz.github.io/Zynchro/en/ |
| Português | https://lenoxlkz.github.io/Zynchro/pt/ |
| Bahasa Indonesia | https://lenoxlkz.github.io/Zynchro/id/ |
| 日本語 | https://lenoxlkz.github.io/Zynchro/ja/ |
| 中文（简体） | https://lenoxlkz.github.io/Zynchro/zh-Hans/ |
| 中文（繁體） | https://lenoxlkz.github.io/Zynchro/zh-Hant/ |

Based on the source of [MetrolistGroup/metroserver] (fork), extended with the
REST + WebSocket/JSON protocol of BitChord ([TeamBitChord/BitChord]) and the
"listen 2gather" protocol of Mochy ([realidkroo/Mochy-Music]) beside the
original WebSocket/Protobuf+gzip protocol. Agent-facing technical notes —
code map, fix log with root causes, invariants — live in
[AGENTS.md](./AGENTS.md).

## Table of contents

- [How it works](#how-it-works)
- [Client setup](#client-setup)
- [Deployment](#deployment)
- [Test suite](#test-suite)
- [Run](#run)
- [Beta status](#beta-status)
- [Documentation in Spanish](#documentación-en-español)
- [License](#license)

## How it works

- **One TCP listener** (hyper 1.x + metroserver's hand-rolled dispatcher)
  serves the three adapters below; the protocol-agnostic core
  (`Server`/`Room`/`RoomState` from metroserver) remains the single source
  of truth per room.
- **Metrolist** — `/ws` (also `/ws/` and a root `/` upgrade alias for URLs
  without a path), binary Protobuf (`metroproto/`) with gzip envelopes.
- **BitChord** — REST (`/healthz`, `/api/time`, `POST /api/parties`,
  `/join`, `/leave`, `GET /api/parties/{code}` with Bearer, `/preview`) and
  `GET /ws/parties/{code}` authenticated via `Authorization: Bearer <token>`
  (or the `bitchord.token.<hex>` subprotocol for browsers). JSON frames:
  `welcome`, `state` (also a 5-second heartbeat), `queue`, `members`,
  `activity`, `pong`, `error`, `bye`.
- **Mochy** — "listen 2gather" v1: `GET /l2g/health`, `POST /l2g/rooms`
  (create → `{code, socket, hostKey}`), `GET /l2g/rooms/{code}` and
  `/l2g/rooms/{code}/ws` with `hello`/`welcome`/`members`/`state`/`suggest`/
  `play`/`ready`/`start` frames. Autoplay uses Mochy's three-frame
  **start barrier**: `load` to guests → each answers `ready` → the server
  emits `start` with `atServerMs` so the whole room begins together.
- **Bidirectional translation**: every core mutation is fanned out in each
  socket's native format — Protobuf+gzip to Metrolist, camelCase JSON to
  BitChord, l2g JSON to Mochy — and controls from any app mutate the shared
  core. A room can mix a Mochy host with Metrolist and BitChord guests (and
  any other combination).
- **One room code, three faces**: Metrolist requires exactly 8 alphanumeric
  characters to join; BitChord requires exactly 6; Mochy's input only
  accepts digits. Zynchro generates **8-digit codes** — the universal subset:
  the same code works unchanged in all three apps. The 6-char alias (= first
  6 chars) resolves by unique prefix, and every `party` payload exposes the
  full code as `fullCode`. Cross-joining works **both ways**: a Metrolist
  code (8 digits) types directly into BitChord and Mochy, and a BitChord
  code (6 digits) joins in Metrolist by appending `00` — the resolver
  treats the padding as an alias of the same room, so one shared code
  family covers all three apps.
- **Host invariants preserved across protocols**: with a Metrolist host, a
  guest's track change from BitChord or Mochy is delivered to the host as a
  **suggestion** (upstream Metrolist invariant, same as BitChord's Go
  backend); with a BitChord/Mochy host, joins are auto-approved; the host's
  `hostOnlyControl` flag blocks guest playback actions from every protocol
  (`MayControl`).
- **Unified sessions/tokens**: BitChord Bearer tokens are the core's session
  tokens; they persist in `redb` with the rest of the state and work for
  both reconnect (Metrolist) and rejoin (BitChord/Mochy via `memberId`).

Field-tested on real devices across eight rounds of fixes — see
[Beta status](#beta-status) and [AGENTS.md](./AGENTS.md) for the full
root-cause log.

## Client setup

Each app expects the server URL in its own scheme — set it in the app's
"custom server" setting exactly as follows:

- **Metrolist** → server URL must start with **`wss://`** when pointing at a
  public server (Render, Railway or a VPS behind HTTPS); use `ws://` only on
  a local network.
  Example: `wss://your-server.onrender.com`
  The app takes the URL **literally** — it does not append any path, and its
  URL policy only accepts `wss://` for public hosts. Both `wss://host` and
  `wss://host/ws` work: Zynchro serves the protobuf WebSocket on `/ws`,
  `/ws/` and `/` (root, when the request is a WebSocket upgrade). A URL
  without `wss://` is rejected by the app itself (and a plain `ws://` URL to
  an HTTPS host fails the handshake).
- **BitChord** → the server URL is simply the one Render, Railway or the VPS
  assigns you.
  Example: `https://your-server.onrender.com`
  The app builds its own paths (`/healthz`, `/api/*`, `/ws/parties/*`) from
  that base — all served by this instance.
- **Mochy** → add the server in the app's Together settings; it accepts the
  address with or without `https://` and `/l2g`.
  Example: `https://your-server.onrender.com`
  The app normalizes the URL, then checks `GET /l2g/health` (`protocol == 1`,
  `mode == "rooms"`) and shows the server's pill in green.

Quick check in a browser: `https://<your-server>/` returns a service-info
JSON listing all three protocols' endpoints.

## Deployment

The server is a single static binary speaking plain HTTP/WS on `PORT` — no
TLS termination of its own, so put it behind the platform's proxy (all three
providers terminate TLS and forward HTTP + WebSocket automatically).

**Docker** (also works on Railway's "Deploy from repo" and Render's Docker
environment, `./Dockerfile`):

```bash
docker build -t zynchro .
docker run -p 8080:8080 -v zynchro-data:/data zynchro
```

- **Render** (easiest): New → Web Service → deploy from a Git repository →
  paste `https://github.com/Lenoxlkz/Zynchro.git`. Select the Docker
  environment so Render builds the repository's `Dockerfile`; use port
  `8080` (Render sets `PORT`; the health check path is `/healthz`). Add a
  persistent disk mounted at `/data` and set `DATABASE_FILE=/data/zynchro.db`
  (or just use the repo's `render.yaml` blueprint).
- **Railway**: New Project → Deploy from GitHub repo → the `railway.json`
  runs `cargo build --release` and starts the binary; set
  `DATABASE_FILE=/data/zynchro.db` and attach a volume at `/data`.
- **VPS**: copy the musl binary; `deploy/vps/zynchro.service` is a drop-in
  systemd unit (`ExecStart=/opt/zynchro/zynchro`, user `zynchro`, hardened).

Environment variables: `PORT` (Render/Railway inject it automatically),
`DATABASE_FILE` (keep it on a persistent disk so sessions and rooms survive
restarts), `UA_POLICY_FILE`, `UA_ADMIN_TOKEN`, `TRUSTED_PROXY_CIDRS` (set it
to your platform's proxy ranges so per-IP limits count real clients).

Deploy troubleshooting notes (Docker musl target, health-check ports) are
kept in [AGENTS.md](./AGENTS.md); CI builds the Docker image and smoke-tests
`/healthz` under an injected `PORT` on every push, so a broken Dockerfile
fails in GitHub Actions before reaching Render.

## Test suite

`cargo test` — **199 tests, all green** (suite snapshot; per-suite detail in
[AGENTS.md](./AGENTS.md)):

| Suite | Tests | Covers |
| --- | --- | --- |
| `store_tests` | 22 | redb persistence, migrations, legacy formats |
| `parity_protocol` | 15 | wire codec parity (gzip envelopes, protobuf fields) |
| `parity_rooms_playback` | 30 | room/playback semantics parity incl. queue skips |
| `parity_lifecycle_sync` | 29 | reconnects, failover, cleanup, code formats |
| `server_smoke` | 30 | end-to-end Metrolist WS flows incl. handshake aliases |
| `bridge_integration` | 12 | BitChord REST lifecycle, shared-room sync both ways |
| `mochy_integration` | 7 | Mochy l2g v1 end-to-end incl. the start barrier |
| `bitchord_native_controls` | 7 | native BitChord controls + host-only locking |
| in-crate unit tests | 45 | codes, wire, models |

CI runs `fmt --check`, `clippy` (zero warnings), the full suite, and a
Docker smoke test on every push (see [ci.yml](.github/workflows/ci.yml)).

## Run

```bash
# Requirements: Rust 1.100 (rust-toolchain.toml pins it) and protoc.
# If protoc is not in PATH: export PROTOC=/path/to/protoc
cargo run --release                       # PORT=8080 by default
PORT=9001 DATABASE_FILE=/data/db.redb UA_POLICY_FILE=ua_policy.json ./zynchro
```

Static musl binary:

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
# → target/x86_64-unknown-linux-musl/release/zynchro (static-pie)
```

## Beta status

**Field-tested on real devices** over a public deployment across eight rounds
of on-device testing by the maintainer: stable, fluid connections from all
three apps into shared rooms on a single instance, synchronized playback with
no audible heartbeat, cross-protocol suggestions, pending-join approval from
a Metrolist host for guests of every app, and Mochy's start barrier verified
against its reference implementation (`LocalRoom`). The full root-cause log —
ten classes of bugs found in the field, each traced to the shipped app
source and fixed with a regression test — lives in [AGENTS.md](./AGENTS.md).

A practical note worth repeating: the three apps take room codes in
slightly different shapes, so the server emits **8-digit codes** that work
unchanged in Metrolist, and their 6-digit short form joins BitChord and
Mochy directly. In the other direction, a 6-digit BitChord code reaches
Metrolist by appending `00` — the resolver undoes the padding and lands
on the same room. One code family, three front doors.

Also by design (not a bug): Mochy's app never sends the profile photo or
handle to remote servers — only the name — so avatars cannot appear on
Zynchro or on Mochy's own official server; Mochy's covers must be `https://`
URLs.

## Documentation in Spanish

**Zynchro** reúne tres apps de música en salas de escucha compartidas: los
usuarios de **Metrolist**, **BitChord** y **Mochy** se conectan a la *misma
instancia en un único puerto*, crean salas compartidas y escuchan música
sincronizada entre las tres plataformas de forma transparente — **sin
modificar los clientes** (todas permiten configurar una URL de servidor
personalizada). Una sala, un núcleo, tres protocolos.

Basado en el código de [metroserver] (fork), extendido con el protocolo
REST + WebSocket/JSON de BitChord y el protocolo «listen 2gather» de Mochy
junto al original WebSocket/Protobuf+gzip. La memoria técnica completa —
mapa del código, invariantes y registro de correcciones con causa raíz —
está en [AGENTS.md](./AGENTS.md).

### Cómo funciona

- **Un listener TCP** (hyper 1.x + despachador manual de metroserver) sirve
  los tres adaptadores; el núcleo agnóstico de protocolo
  (`Server`/`Room`/`RoomState`) sigue siendo la única fuente de verdad por
  sala.
- **Metrolist** — `/ws` (con alias `/ws/` y `/` para URLs sin camino),
  Protobuf binario (`metroproto/`) con envelopes gzip.
- **BitChord** — REST (`/healthz`, `/api/time`, `POST /api/parties`,
  `/join`, `/leave`, `GET /api/parties/{code}` con Bearer, `/preview`) y
  `GET /ws/parties/{code}` autenticado con `Authorization: Bearer <token>`
  (o el subprotocolo `bitchord.token.<hex>` para navegadores). Frames JSON:
  `welcome`, `state` (también heartbeat de 5 s), `queue`, `members`,
  `activity`, `pong`, `error`, `bye`.
- **Mochy** — «listen 2gather» v1: `GET /l2g/health`,
  `POST /l2g/rooms` (crea → `{code, socket, hostKey}`),
  `GET /l2g/rooms/{code}` y `/l2g/rooms/{code}/ws` con frames
  `hello`/`welcome`/`members`/`state`/`suggest`/`play`/`ready`/`start`.
  El autoplay usa la **barrera de arranque** de Mochy: `load` a los
  invitados → cada uno responde `ready` → el servidor emite `start` con
  `atServerMs` y toda la sala arranca a la vez.
- **Traducción bidireccional**: cada mutación del núcleo se difunde en el
  formato nativo de cada socket — Protobuf+gzip a Metrolist, JSON camelCase
  a BitChord, JSON l2g a Mochy — y los controles de cualquier app mutan el
  núcleo compartido. Una sala puede mezclar anfitrión Mochy con invitados
  Metrolist y BitChord (y cualquier otra combinación).
- **Una sala, un código, tres caras**: Metrolist exige 8 caracteres
  alfanuméricos; BitChord, 6; el input de Mochy solo acepta dígitos. Zynchro
  genera **códigos de 8 dígitos puros** — el subconjunto universal: el mismo
  código funciona tal cual en las tres apps. El alias de 6 (= primeros 6
  caracteres) resuelve por prefijo único, y todo payload `party` expone el
  código completo como `fullCode`. El cross-join funciona **en ambos
  sentidos**: un código de Metrolist (8 dígitos) se teclea tal cual en
  BitChord y Mochy, y un código de BitChord (6 dígitos) entra en Metrolist
  añadiendo `00` — el resolvedor trata el relleno como alias de la misma
  sala, así que una sola familia de códigos cubre las tres apps.
- **Invariantes del anfitrión entre protocolos**: con anfitrión Metrolist,
  el cambio de pista de un invitado BitChord o Mochy se entrega al
  anfitrión como **sugerencia** (invariante upstream de Metrolist, igual
  que el backend Go de BitChord); con anfitrión BitChord/Mochy, los joins
  se auto-aprueban; el flag `hostOnlyControl` del anfitrión bloquea las
  acciones de reproducción de invitados de **todos** los protocolos
  (`MayControl`).
- **Sesiones/tokens unificados**: los Bearer de BitChord son los tokens de
  sesión del núcleo; persisten en `redb` y valen para reconnect y rejoin
  (BitChord/Mochy vía `memberId`).

### Configuración de clientes

Cada app espera la URL del servidor con su propio esquema — ponla en el
ajuste "servidor personalizado" de cada app exactamente así:

- **Metrolist** → la URL debe empezar con **`wss://`** al apuntar a un
  servidor público (Render, Railway o un VPS con HTTPS); `ws://` solo en
  red local.
  Ejemplo: `wss://tu-servidor.onrender.com`
  La app usa la URL **literal** — no añade ningún camino, y su política solo
  acepta `wss://` para hosts públicos. Funcionan igual `wss://host` y
  `wss://host/ws`: Zynchro sirve el WebSocket protobuf en `/ws`, `/ws/` y
  `/` (raíz, cuando la petición es un upgrade). Una URL sin `wss://` la
  rechaza la propia app.
- **BitChord** → la URL del servidor es la que te asigne Render, Railway o
  el VPS.
  Ejemplo: `https://tu-servidor.onrender.com`
  La app construye sus propios caminos (`/healthz`, `/api/*`,
  `/ws/parties/*`) desde esa base — todos servidos por esta instancia.
- **Mochy** → añade el servidor en los ajustes Together de la app; acepta la
  dirección con o sin `https://` y `/l2g`.
  Ejemplo: `https://tu-servidor.onrender.com`
  La app normaliza la URL y comprueba `GET /l2g/health` (`protocol == 1`,
  `mode == "rooms"`); la pastilla del servidor se pinta en verde.

Verificación rápida en el navegador: `https://<tu-servidor>/` devuelve un
JSON de info del servicio con los endpoints de los tres protocolos.

### Despliegue

El servidor es un único binario estático que habla HTTP/WS plano en `PORT` —
sin TLS propio: siempre detrás del proxy de la plataforma (los tres
proveedores terminan HTTPS y reenvían HTTP + WebSocket automáticamente).

**Docker** (también sirve para «Deploy from repo» de Railway y el entorno
Docker de Render, `./Dockerfile`):

```bash
docker build -t zynchro .
docker run -p 8080:8080 -v zynchro-data:/data zynchro
```

- **Render** (el más fácil): New → Web Service → desplegar desde repositorio
  Git → pega `https://github.com/Lenoxlkz/Zynchro.git`. Elige el entorno
  Docker para que Render construya el `Dockerfile` del repo; puerto `8080`
  (Render inyecta `PORT`; el health check es `/healthz`). Añade un disco
  persistente montado en `/data` y fija `DATABASE_FILE=/data/zynchro.db`
  (o usa directamente el blueprint `render.yaml` del repo).
- **Railway**: New Project → Deploy from GitHub repo — el `railway.json`
  compila (`cargo build --release`) y arranca el binario; fija
  `DATABASE_FILE=/data/zynchro.db` y adjunta un volumen en `/data`.
- **VPS**: copia el binario musl; `deploy/vps/zynchro.service` es una
  unidad systemd lista para usar (`ExecStart=/opt/zynchro/zynchro`, usuario
  `zynchro`, endurecida).

Variables de entorno: `PORT` (Render/Railway lo inyectan solos),
`DATABASE_FILE` (mantenlo en un disco persistente para que sesiones y salas
sobrevivan a los reinicios), `UA_POLICY_FILE`, `UA_ADMIN_TOKEN`,
`TRUSTED_PROXY_CIDRS` (ponlo en los rangos del proxy de tu plataforma para
que los límites por IP cuenten clientes reales).

Las notas de troubleshooting de despliegue (target musl del Docker, puertos
del health check) están en [AGENTS.md](./AGENTS.md); la CI construye la
imagen Docker y comprueba `/healthz` con un `PORT` inyectado en cada push,
así que un Dockerfile roto falla en GitHub Actions antes de llegar a
Render.

### Suite de pruebas

`cargo test` — **199 tests en verde** (detalle por suite en
[AGENTS.md](./AGENTS.md)): 22 de persistencia, 15 de códec, 30+29 de paridad
de salas/ciclo de vida, 30 de humo end-to-end Metrolist, 12 de integración
híbrida BitChord, 7 de protocolo Mochy l2g completo, 7 de controles nativos
BitChord y 45 de unidad internas. La CI ejecuta `fmt --check`, `clippy`
(cero avisos), la suite completa y un smoke de Docker en cada push.

### Ejecución

```bash
# Requisitos: Rust 1.100 (rust-toolchain.toml lo fija) y protoc.
# Si protoc no está en PATH: export PROTOC=/ruta/a/protoc
cargo run --release                       # PORT=8080 por defecto
PORT=9001 DATABASE_FILE=/data/db.redb UA_POLICY_FILE=ua_policy.json ./zynchro
```

Binario estático musl:

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
# → target/x86_64-unknown-linux-musl/release/zynchro (static-pie)
```

### Estado beta

**Probado en campo con dispositivos reales** sobre un despliegue público, a
lo largo de ocho rondas de pruebas del mantenedor: conexiones estables y
fluidas desde las tres apps en salas compartidas sobre una misma instancia,
reproducción sincronizada sin latido audible, sugerencias entre protocolos,
aprobación pendiente de joins por el anfitrión Metrolist para invitados de
cualquier app, y la barrera de arranque de Mochy verificada contra su
implementación de referencia (`LocalRoom`). El registro completo de
causas raíz — diez clases de bugs encontrados en campo, cada uno rastreado
al código de la app y corregido con test de regresión — está en
[AGENTS.md](./AGENTS.md).

Nota práctica que conviene repetir: las tres apps aceptan los códigos de
sala con formas ligeramente distintas, así que el servidor emite
**códigos de 8 dígitos** que funcionan tal cual en Metrolist, y su forma
corta de 6 entra directo en BitChord y Mochy. En el otro sentido, un
código de 6 dígitos de BitChord llega a Metrolist añadiendo `00` — el
resolvedor revierte el relleno y cae en la misma sala. Una familia de
códigos, tres puertas.

También por diseño (no es un bug): la app de Mochy nunca envía la foto de
perfil ni el handle a servidores remotos — solo el nombre — así que los
avatares no pueden aparecer en Zynchro ni en el servidor oficial de Mochy;
las carátulas de Mochy deben ser URLs `https://`.

## License

Zynchro is licensed under the GNU General Public License v3.0 only
(GPL-3.0-only). Copyright (C) 2026 Lenoxlkz. See [LICENSE](./LICENSE) for
the complete terms.

Zynchro está publicado bajo la Licencia Pública General GNU v3.0
(GPL-3.0-only). Copyright (C) 2026 Lenoxlkz. Consulta [LICENSE](./LICENSE)
para ver los términos completos.

[MetrolistGroup/metroserver]: https://github.com/MetrolistGroup/metroserver
[TeamBitChord/BitChord]: https://github.com/TeamBitChord/BitChord
[realidkroo/Mochy-Music]: https://github.com/realidkroo/Mochy-Music
[metroserver]: https://github.com/MetrolistGroup/metroserver
