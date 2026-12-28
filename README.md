# Zynchro

[![CI](https://github.com/Lenoxlkz/Zynchro/actions/workflows/ci.yml/badge.svg)](https://github.com/Lenoxlkz/Zynchro/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-289%20passed-brightgreen)](./AGENTS.md)
[![Rust](https://img.shields.io/badge/rust-1.100-orange)](./rust-toolchain.toml)
[![Deploy](https://img.shields.io/badge/deploy-Docker%20%7C%20Render%20%7C%20Railway%20%7C%20VPS-informational)](#deployment)
[![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](./LICENSE)

**Zynchro** unites the listeners of **Metrolist**, **BitChord** and **Mochy** in the same
shared room: one server, one address — and the three apps see the same room, the same
queue and the same playback, in sync. No app has to be modified: each one already has a
setting to point it at a server of your own.

One room. One core. Three languages. Visit the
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

## What comes from the original project — and what we built

Zynchro started from **[metroserver]**, the open-source server behind Metrolist. From it we
took a starting point and a working example: we studied how its backend is put together —
how a listening-room server receives connections, looks after its rooms and remembers
things between restarts. That architecture served us as a map for understanding how a
server like this works. It is not, however, the way Zynchro runs today.

What Zynchro actually runs is its own engine. A room in Zynchro lives in a normalized
model of our own — one neutral way of saying "this is the queue, these are the people,
this is where the song is" — that none of the three apps speaks natively. On top of that
model we built:

- **the Metrolist side** — kept from the original project, and reworked to talk to our
  model instead of to itself;
- **the BitChord side** — built here, so BitChord's own way of talking (its web calls
  and its JSON messages) reaches the same rooms;
- **the Mochy side** — built here too, for Mochy's "listen 2gather" protocol;
- **the live translation between the three** — any app can host, any app can join, and
  a track change suggested from any app reaches the others in their own language, in
  both directions;
- **the room-code system** — one family of 8-digit codes that all three apps can type
  (a 6-digit short form for BitChord and Mochy; appending `00` to the 6-digit form
  lands in Metrolist, same room);
- **the field hardening** — ten classes of field bugs found across eight rounds of
  testing on real devices, each traced to its root cause and covered by a regression
  test (the log lives in [AGENTS.md](./AGENTS.md)).

We do not depend on the apps: Zynchro is a server with its own model, and the three apps
are the three faces it can be seen from. The deep technical detail — how the three
protocols are fused, and the full test inventory — lives in [AGENTS.md](./AGENTS.md),
next to the correction log.

## Client setup

Each app expects the server URL in its own scheme — set it in the app's "custom server"
setting exactly as follows:

- **Metrolist** → server URL must start with **`wss://`** when pointing at a public
  server (Render, Railway or a VPS behind HTTPS); use `ws://` only on a local network.
  Example: `wss://your-server.onrender.com`
  The app takes the URL **literally** — it does not append any path, and its URL policy
  only accepts `wss://` for public hosts. Both `wss://host` and `wss://host/ws` work:
  Zynchro serves the Metrolist WebSocket on `/ws`, `/ws/` and `/` (root, when the
  request is a WebSocket upgrade). A URL without `wss://` is rejected by the app itself.
- **BitChord** → the server URL is simply the one Render, Railway or the VPS assigns
  you.
  Example: `https://your-server.onrender.com`
  The app builds its own paths (`/healthz`, `/api/*`, `/ws/parties/*`) from that base —
  all served by this instance.
- **Mochy** → add the server in the app's Together settings; it accepts the address
  with or without `https://` and `/l2g`.
  Example: `https://your-server.onrender.com`
  The app normalizes the URL, then checks `GET /l2g/health` (`protocol == 1`,
  `mode == "rooms"`) and shows the server's pill in green.

Quick check in a browser: `https://<your-server>/` returns a service-info JSON listing
all three protocols' endpoints.

## Deployment

The server is a single self-contained program that speaks plain HTTP and WebSocket. It
does not encrypt by itself — the hosting platform you pick does the `https://` part
for you. Any of these four ways works:

**Docker** (also works on Railway's "Deploy from repo" and Render's Docker
environment, `./Dockerfile`):

```bash
docker build -t zynchro .
docker run -p 8080:8080 -v zynchro-data:/data zynchro
```

- **Render** (easiest): New → Web Service → deploy from a Git repository → paste
  `https://github.com/Lenoxlkz/Zynchro.git`. Select the Docker environment so Render
  builds the repository's `Dockerfile`; use port `8080` (Render sets `PORT`; the health
  check path is `/healthz`). Add a persistent disk mounted at `/data` and set
  `DATABASE_FILE=/data/zynchro.db` (or just use the repo's `render.yaml` blueprint).
- **Railway**: New Project → Deploy from GitHub repo → the `railway.json` runs
  `cargo build --release` and starts the binary; set `DATABASE_FILE=/data/zynchro.db`
  and attach a volume at `/data`.
- **VPS**: drop in the self-contained Linux binary; `deploy/vps/zynchro.service` is a
  drop-in systemd unit (`ExecStart=/opt/zynchro/zynchro`, user `zynchro`, hardened).

Environment variables: `PORT` (Render/Railway inject it automatically),
`DATABASE_FILE` (keep it on a persistent disk so sessions and rooms survive restarts),
`UA_POLICY_FILE`, `UA_ADMIN_TOKEN`, `TRUSTED_PROXY_CIDRS` (set it to your platform's
proxy ranges so per-IP limits count real clients), `JAM_ALLOWED_ORIGINS`
(comma-separated web origins allowed for CORS/WebSocket, empty = none),
`JAM_PUBLIC_ORIGIN` (public origin used in `/invite/{code}` links),
`JAM_PRESENCE_INTERVAL_SEC` (default 300) and `JAM_WEBSOCKET_MAX_BYTES`
(BitChord frame cap, default 131072).

Deploy troubleshooting notes (Docker musl target, health-check ports) are kept in
[AGENTS.md](./AGENTS.md); CI builds the Docker image and smoke-tests `/healthz` under
an injected `PORT` on every push, so a broken Dockerfile fails in GitHub Actions
before reaching Render.

## Run

```bash
# Requirements: Rust 1.100 (rust-toolchain.toml pins it) and protoc.
# If protoc is not in PATH: export PROTOC=/path/to/protoc
cargo run --release                       # PORT=8080 by default
PORT=9001 DATABASE_FILE=/data/db.redb UA_POLICY_FILE=ua_policy.json ./zynchro
```

Self-contained static binary for a VPS (no libraries needed on the target machine):

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

## Beta status

**Field-tested on real devices** over a public deployment, across eight on-device
rounds by the maintainer:

- stable, fluid connections from all three apps into shared rooms on a single
  instance;
- synchronized playback, with no audible heartbeat;
- cross-protocol suggestions;
- pending-join approval from a Metrolist host for guests of every app;
- Mochy's start barrier verified against its reference implementation (`LocalRoom`).

The full root-cause log — ten classes of bugs found in the field, each traced to the
shipped app source and fixed with a regression test — lives in [AGENTS.md](./AGENTS.md).

A practical note worth repeating: the canonical room code has **8 digits**; Metrolist
uses it, while BitChord and Mochy use the **6-digit alias** formed by its first 6
digits. In the other direction, a 6-digit code from **BitChord or Mochy** reaches
Metrolist by appending `00` — the resolver undoes the padding and lands on the same
room. One code family, three front doors.

Also by design (not a bug): Mochy's app never sends the profile photo or handle to
remote servers — only the name — so avatars cannot appear on Zynchro or on Mochy's
own official server; Mochy's covers must be `https://` URLs. Playback speed set
by a Mochy host is tracked by the room and every sync/heartbeat carries the
correct position, but Metrolist/BitChord have no speed field and play at 1×
between corrections, so in mixed rooms they drift until the next sync.

## Documentation in Spanish

**Zynchro** reúne en una misma sala a quienes escuchan con **Metrolist**, **BitChord**
y **Mochy**: un servidor, una dirección — y las tres apps ven la misma sala, la misma
cola y la misma reproducción, sincronizadas. Ninguna app tiene que modificarse: cada
una ya tiene un ajuste para apuntarla a un servidor propio.

Una sala. Un núcleo. Tres idiomas. Visita la
[página del proyecto](https://lenoxlkz.github.io/Zynchro/).

### Qué viene del proyecto original — y qué construimos aquí

Zynchro nació de **[metroserver]**, el servidor de código abierto detrás de Metrolist. De
él tomamos un punto de partida y un ejemplo vivo: estudiamos cómo está armado su
backend — cómo un servidor de salas de escucha recibe conexiones, cuida sus salas y
recuerda cosas entre reinicios. Esa arquitectura nos sirvió de mapa para entender cómo
funciona un servidor así. No es, sin embargo, la forma en que Zynchro funciona hoy.

Lo que Zynchro ejecuta de verdad es motor propio. Una sala en Zynchro vive en un modelo
normalizado nuestro — una sola forma neutral de decir «esta es la cola, estas son las
personas, por aquí va la canción» — que ninguna de las tres apps habla de forma nativa.
Sobre ese modelo construimos:

- **el lado Metrolist** — conservado del proyecto original y adaptado para hablar con
  nuestro modelo en vez de hablarse a sí mismo;
- **el lado BitChord** — construido aquí, para que el idioma propio de BitChord (sus
  llamadas web y sus mensajes JSON) llegue a las mismas salas;
- **el lado Mochy** — también construido aquí, para su protocolo «listen 2gather»;
- **la traducción en vivo entre los tres** — cualquier app puede ser anfitriona,
  cualquier app puede unirse, y un cambio de pista sugerido desde cualquier app llega
  a las demás en su propio idioma, en ambos sentidos;
- **el sistema de códigos de sala** — una familia de códigos de 8 dígitos que las tres
  apps pueden teclear (forma corta de 6 para BitChord y Mochy; añadir `00` a la forma
  de 6 devuelve a Metrolist, a la misma sala);
- **el endurecimiento en campo** — diez clases de bugs de campo halladas a lo largo de
  ocho rondas de pruebas en dispositivos reales, cada una rastreada a su causa raíz y
  cubierta con test de regresión (el registro está en [AGENTS.md](./AGENTS.md)).

No dependemos de las apps: Zynchro es un servidor con modelo propio, y las tres apps
son las tres caras desde las que se lo puede ver. El detalle técnico de fondo — cómo se
fusionan los protocolos y el inventario completo de pruebas — vive en [AGENTS.md](./AGENTS.md),
junto al registro de correcciones.

### Configuración de clientes

Cada app espera la URL del servidor con su propio esquema — ponla en el ajuste
"servidor personalizado" de cada app exactamente así:

- **Metrolist** → la URL debe empezar con **`wss://`** al apuntar a un servidor
  público (Render, Railway o un VPS con HTTPS); `ws://` solo en red local.
  Ejemplo: `wss://tu-servidor.onrender.com`
  La app usa la URL **literal** — no añade ningún camino, y su política solo acepta
  `wss://` para hosts públicos. Funcionan igual `wss://host` y `wss://host/ws`:
  Zynchro sirve el WebSocket de Metrolist en `/ws`, `/ws/` y `/` (raíz, cuando la
  petición es un upgrade). Una URL sin `wss://` la rechaza la propia app.
- **BitChord** → la URL del servidor es la que te asigne Render, Railway o el VPS.
  Ejemplo: `https://tu-servidor.onrender.com`
  La app construye sus propios caminos (`/healthz`, `/api/*`, `/ws/parties/*`) desde
  esa base — todos servidos por esta instancia.
- **Mochy** → añade el servidor en los ajustes Together de la app; acepta la
  dirección con o sin `https://` y `/l2g`.
  Ejemplo: `https://tu-servidor.onrender.com`
  La app normaliza la URL y comprueba `GET /l2g/health` (`protocol == 1`,
  `mode == "rooms"`); la pastilla del servidor se pinta en verde.

Verificación rápida en el navegador: `https://<tu-servidor>/` devuelve un JSON de info
del servicio con los endpoints de los tres protocolos.

### Despliegue

El servidor es un único programa autocontenido que habla HTTP y WebSocket planos. No
cifra por sí mismo — la plataforma de hosting que elijas hace la parte del `https://`
por ti. Cualquiera de estas cuatro vías sirve:

**Docker** (también sirve para «Deploy from repo» de Railway y el entorno Docker de
Render, `./Dockerfile`):

```bash
docker build -t zynchro .
docker run -p 8080:8080 -v zynchro-data:/data zynchro
```

- **Render** (el más fácil): New → Web Service → desplegar desde repositorio Git →
  pega `https://github.com/Lenoxlkz/Zynchro.git`. Elige el entorno Docker para que
  Render construya el `Dockerfile` del repo; puerto `8080` (Render inyecta `PORT`; el
  health check es `/healthz`). Añade un disco persistente montado en `/data` y fija
  `DATABASE_FILE=/data/zynchro.db` (o usa directamente el blueprint `render.yaml` del
  repo).
- **Railway**: New Project → Deploy from GitHub repo → el `railway.json` compila
  (`cargo build --release`) y arranca el binario; fija
  `DATABASE_FILE=/data/zynchro.db` y adjunta un volumen en `/data`.
- **VPS**: copia el binario autocontenido de Linux; `deploy/vps/zynchro.service` es
  una unidad systemd lista para usar (`ExecStart=/opt/zynchro/zynchro`, usuario
  `zynchro`, endurecida).

Variables de entorno: `PORT` (Render/Railway lo inyectan solos), `DATABASE_FILE`
(mantenlo en un disco persistente para que sesiones y salas sobrevivan a los
reinicios), `UA_POLICY_FILE`, `UA_ADMIN_TOKEN`, `TRUSTED_PROXY_CIDRS` (ponlo en los
rangos del proxy de tu plataforma para que los límites por IP cuenten clientes
reales), `JAM_ALLOWED_ORIGINS` (orígenes web permitidos para CORS/WebSocket,
separados por comas; vacío = ninguno), `JAM_PUBLIC_ORIGIN` (origen público
para los enlaces `/invite/{code}`), `JAM_PRESENCE_INTERVAL_SEC` (defecto 300)
y `JAM_WEBSOCKET_MAX_BYTES` (tope de frame BitChord, defecto 131072).

Las notas de troubleshooting de despliegue (target musl del Docker, puertos del health
check) están en [AGENTS.md](./AGENTS.md); la CI construye la imagen Docker y comprueba
`/healthz` con un `PORT` inyectado en cada push, así que un Dockerfile roto falla en
GitHub Actions antes de llegar a Render.

### Ejecución

```bash
# Requisitos: Rust 1.100 (rust-toolchain.toml lo fija) y protoc.
# Si protoc no está en PATH: export PROTOC=/ruta/de/protoc
cargo run --release                       # PORT=8080 por defecto
PORT=9001 DATABASE_FILE=/data/db.redb UA_POLICY_FILE=ua_policy.json ./zynchro
```

Binario estático y autocontenido para un VPS (sin bibliotecas en la máquina destino):

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

### Estado beta

**Probado en campo con dispositivos reales** sobre un despliegue público, a lo largo
de ocho rondas de pruebas del mantenedor:

- conexiones estables y fluidas desde las tres apps en salas compartidas sobre una
  misma instancia;
- reproducción sincronizada sin latido audible;
- sugerencias entre protocolos;
- aprobación pendiente de joins por el anfitrión Metrolist para invitados de cualquier
  app;
- la barrera de arranque de Mochy verificada contra su implementación de referencia
  (`LocalRoom`).

El registro completo de causas raíz — diez clases de bugs encontrados en campo, cada
uno rastreado al código de la app y corregido con test de regresión — está en
[AGENTS.md](./AGENTS.md).

Nota práctica que conviene repetir: el código canónico tiene **8 dígitos**; Metrolist
lo usa tal cual, mientras BitChord y Mochy usan el **alias de 6 dígitos** formado por
sus primeros 6. En sentido inverso, un código de 6 dígitos de **BitChord o Mochy**
llega a Metrolist añadiendo `00` — el resolvedor revierte el relleno y llega a la
misma sala. Una familia de códigos, tres puertas.

También por diseño (no es un bug): la app de Mochy nunca envía la foto de perfil ni el
handle a servidores remotos — solo el nombre — así que los avatares no pueden aparecer
en Zynchro ni en el servidor oficial de Mochy; las carátulas de Mochy deben ser URLs
`https://`. La velocidad que fija un anfitrión Mochy la sigue la sala y cada
sync/heartbeat lleva la posición correcta, pero Metrolist/BitChord no tienen
campo de velocidad y reproducen a 1× entre correcciones: en salas mixtas
derivan hasta el siguiente sync.

## License

Zynchro is licensed under the GNU General Public License v3.0 only
(GPL-3.0-only). Copyright (C) 2026 Lenoxlkz. See [LICENSE](./LICENSE) for
the complete terms.

Zynchro está publicado bajo la Licencia Pública General GNU v3.0
(GPL-3.0-only). Copyright (C) 2026 Lenoxlkz. Consulta [LICENSE](./LICENSE)
para ver los términos completos.

[metroserver]: https://github.com/MetrolistGroup/metroserver
