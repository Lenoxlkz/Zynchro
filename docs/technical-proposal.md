# Propuesta técnica — Servidor híbrido Metrolist + BitChord (un solo puerto)

Documento de decisiones para el fork de `metroserver` que añade el protocolo REST+WS/JSON de
BitChord junto al protocolo WebSocket/Protobuf+gzip de Metrolist, compartiendo un núcleo de
salas único en un único listener TCP.

## 1. Stack de red y enrutamiento: **Tokio + hyper/tungstenite con despachador manual** (mantener la arquitectura actual de metroserver)

Decisión: **no migrar a Axum**; extender el dispatcher manual de hyper 1.x + tokio-tungstenite
que ya usa `metroserver`, añadiendo las rutas REST/WS de BitChord al `route()` de `http.rs`.

Justificación:

| Criterio | Axum | hyper manual (elegido) |
| --- | --- | --- |
| Latencia | Comparable en el happy path; su torre de `Service`/layers añade una capa de trait objects e indirección por petición | Ruta única `match path`, zero-cost abstraction; el WS ya funciona a nivel de TCP stream tras el upgrade sin buffer intermedio |
| RAM | Cada `Router` trae tower, tower-http, matched-perms, etc. (miles de crates transitivas) | Dependencias ya reducidas al mínimo (hyper-util, http-body-util); sin dependencias nuevas para la parte Metrolist |
| Ergonomía para 2 protocolos | Extractores REST cómodos, pero el WS de Metrolist requiere `ws_route` + custom extraction y el de BitChord subprotocol/`Authorization` custom; acabaríamos envolviendo igual | Un solo `match` en `route()` ya discrimina `/ws`, `/health`, `/uas` y ahora `/healthz`, `/api/*`, `/ws/parties/*` — ambos upgrades reutilizan `validate_upgrade`, `Reservation` y el codec WS existente |
| Compilación estática musl | tower + axum tiran de features amplias de tokio/hyper y compilan ~300 crates más; binario final mayor | Binario actual compila estático con ease; sin crates nuevos la compilación musl sigue siendo rápida y determinista |
| Paridad con upstream | Migrar = reescribir `http.rs`, `websocket.rs`, `client.rs` (writer/reader loops) enteros = miles de líneas nuevas y pérdida del código de timing/poll probado | El fork mantiene la capacidad de absorber upstream con `git merge` (requisito tácito de partir de un fork) |

Extra determinante: el WS de Metrolist en metroserver NO usa tokio-tungstenite para el bucle de
datos (usa su propio framewriter con `try_write`/`try_read_buf` para poder interrumpir writes
bloqueados con `hard_close` y priorizar pongs). Migrar eso a `axum::extract::ws` (tungstenite
puro) obligaría a reescribir el bucle entero y perdería las garantías de no-inanición
(`outbound_flood_does_not_starve_incoming_ping`). El WS de BitChord sí puede usar el mismo path
de upgrade manual: tras `hyper::upgrade::on`, el stream es un `TcpStream` crudo; para BitChord
usamos el mismo lector de frames binarios y enviamos tramas **texto** (JSON).

## 2. Primitivas de concurrencia: **DashMap no; mantener `Registry` global con `RwLock` de parking_lot + `RoomInner` por sala + `sync_gate` por sala**

Decisión: **no introducir DashMap**. El diseño actual de metroserver ya resuelve el problema
que DashMap atacaría, y de forma más fina:

- `Server.registry: RwLock<Registry>` (parking_lot) — solo se escribe en alta frecuencia de
  conexiones/salidas; las lecturas de sala (lookup) son cortísimas (parking_lot RwLock es spin
  + futex, guardas de microsegundos, sin `.await` dentro).
- `Room.inner: RwLock<RoomInner>` — el estado de cada sala se bloquea individualmente; dos
  salas distintas nunca se contienen entre sí.
- `Room.sync_gate: tokio::sync::Mutex<()>` — serializa las *operaciones asíncronas* de una sala
  (join/leave/playback) para que la lógica condicional (host failover, pending joins) sea lineal
  por sala.
- Orden de anidado documentado y fijo: **gate → registry → room.inner** ("delivery gate,
  registry, room state, outbound queue"), y ninguna guarda cruza un `.await`: el patrón
  `let (payload, clients) = { let inner = room.inner.write(); ...; (payload, clients) };` extrae
  los `Arc<Client>` y suelta la guarda ANTES de `broadcast_playback(...)`.

Por qué NO DashMap `<RoomCode, Arc<RwLock<Room>>>`:
1. `Registry` no es solo `rooms`: también indexa `sessions`, `active_tokens`, `user_tokens`,
   `room_tokens`, `sources`, `room_creates` — con DashMap serían shards separados y las
   operaciones transversales (revoke_user, flush_state) necesitarían N lockups inconsistentes
   o un lock global encima, que es justo lo que se quiere evitar.
2. DashMap mantiene el shard bloqueado durante `get()`, y el código actual hace lookup + inserción
   atómica (`rooms.insert` bajo `registry.write()` con chequeo de colisión) que con shards
   habría que rehacer con `entry()` por shard — más fácil romper la paridad.
3. La contención que DashMap eliminaría no existe en la práctica: el lookup de sala es O(1) con
   una guarda de lectura de microsegundos y sin await; los benches del upstream (test
   `concurrent_snapshot_and_playback_delivery_preserve_revision_order`) ejercitan exactamente ese
   camino.
4. `tokio::sync::RwLock<HashMap>` global sería lo peor: una sola cola de escritura async para
   todo el servidor y riesgo de bloquear el runtime con guardas a través de `.await`.

Mantenemos además: codecs WS con `parking_lot::Mutex` para la cola de salida (no async) y
`Notify` para despertar el writer — cero bloqueos de task en la red (verificado por los tests
`hard_close_interrupts_blocked_write...` y `outbound_flood_does_not_starve_incoming_ping`).

## 3. Mapeo de mensajes Metrolist (Protobuf) ↔ BitChord (JSON)

El núcleo agnóstico guarda `RoomState` canónico. Cada adaptador traduce al formato nativo.

### 3.1 Estado completo

| Concepto | Metrolist Protobuf | BitChord JSON |
| --- | --- | --- |
| Sala | `RoomState.room_code` | `party.code` |
| Host | `RoomState.host_id` | `members[].isHost` (el miembro con `true`) |
| Miembros | `repeated UserInfo{user_id, username, is_host, is_connected}` | `members: [{memberId, userId, displayName, avatarUrl?, isHost, connected, joinedAtMs, lastSeenMs}]` |
| Pista actual | `TrackInfo current_track` | `playback.track: Track` |
| En reproducción | `is_playing` | `playback.isPlaying` |
| Posición (ms, a timestamp) | `position` | `playback.positionMs` (+ `anchorMs`) |
| Instante de referencia | `last_update` (UTC ms) | `playback.anchorMs` |
| Cola | `repeated TrackInfo queue` | `queue.items: [Track]`, `queueIndex` |
| Título de cola | `queue_title` | `queueTitle` (custom) |
| Volumen | `volume` | — (no existe en BitChord) |
| Revisión | `revision` | `playback.seq` + `queue.seq` |

### 3.2 Eventos en tiempo real

| Evento | Metrolist `Envelope.type` + payload | BitChord `{"type":...}` |
| --- | --- | --- |
| Crear sala | `create_room` → `room_created{room_code, user_id, session_token}` | `POST /api/parties` → `{"code","token","you","party"}` (REST) |
| Unirse | `join_room` → (host `join_request`) → `join_approved{room_code, user_id, session_token, state}` | `POST /api/parties/{code}/join` (REST) + `welcome{you,party,serverMs}` al abrir `/ws/parties/{code}` |
| Play | `playback_action{action:"play", position, server_time, revision}` broadcast `sync_playback` | `{"type":"control","action":"play","positionMs"}` → broadcast `{"type":"state","playback":{...}}` |
| Pause | `playback_action{action:"pause", position}` | `{"action":"pause"}` |
| Seek | `playback_action{action:"seek", position}` | `{"action":"seek","positionMs"}` (obligatorio) |
| Cambio de pista | `playback_action{action:"change_track", track_info, position=0, revision}` | `{"action":"setTrack","track":{...},"positionMs":0,"isPlaying":true}` |
| Cola add | `playback_action{action:"queue_add", track_info, insert_next}` | `{"action":"queueAdd","track":{...}}` o `{"tracks":[...],"playNext":bool}` |
| Cola remove | `playback_action{action:"queue_remove", track_id}` | `{"action":"queueRemove","videoId":"..."}` (o `{"index":N}`) |
| Cola clear | `playback_action{action:"queue_clear"}` | `{"action":"queueClear"}` |
| Cola reordenar | — (sync_queue con cola nueva) | `{"action":"queueMove","fromIndex","toIndex"}` |
| Siguiente / anterior | `playback_action{action:"skip_next"/"skip_prev"}` | `{"action":"next"}` / `{"action":"previous"}` |
| Volumen | `playback_action{action:"set_volume", volume}` | — |
| Sincronización completa | `request_sync` → `sync_state{current_track, is_playing, position, last_update, queue, revision}` | `{"type":"sync"}` → `{"type":"state",...}`; `{"type":"syncQueue"}` → `{"type":"queue",...}` |
| Reloj | `ping{client_time}` → `pong{client_time, server_receive_time, server_send_time}` | `{"type":"ping","clientMs"}` → `{"type":"pong","clientMs","serverMs"}` |
| Miembro unido | `user_joined{user_id, username}` | (implícito en broadcast `members`) |
| Miembro sale | `user_left` / `user_disconnected` | `members` (frame de membresía) |
| Error | `error{code, message}` | `{"type":"error","error":"code","message"}` |

### 3.3 Traducción de dominio

- **Track**: Metrolist `TrackInfo{id, title, artist, album, duration(ms), thumbnail, suggested_by}`
  ↔ BitChord `Track{videoId, title, artist, thumbnailUrl?, durationMs?, fromAutoplay}`. El
  núcleo usa `TrackRecord` de metroserver; el adaptador BitChord mapea `id↔videoId`,
  `thumbnail↔thumbnailUrl`, `duration↔durationMs`, y `suggested_by`/`album`/`fromAutoplay`
  se conservan en un sidecar `BcTrackMeta` (HashMap<videoId, meta> por sala) para no perder
  fidelidad al retransmitir.
- **Posición/tiempo**: Metrolist guarda `position` a `last_update` (UTC ms). BitChord calcula
  la posición viva como `positionMs + (serverNow - anchorMs)` si `isPlaying`. El núcleo sigue
  el modelo de metroserver (`live_snapshot(now)`); el adaptador BitChord emite `positionMs` +
  `anchorMs` y el lead de 350 ms del original BitChord se sustituye por la compensación de
  tránsito de metroserver (`compensate_action_transit`) que ya resuelve el mismo problema.
- **Roles**: el host de Metrolist es "el que controla"; BitChord distingue `isHost` del flag
  `hostOnlyControl`. El núcleo mantiene `host_id` (única fuente de verdad); `hostOnlyControl`
  se guarda por sala como extensión (`RoomInner.extensions`) y `setMaxMembers`/`kick`/etc. se
  traducen a las primitivas existentes (`kick_user`, límite por sala).
- **Secuencias**: `revision` (metroserver, u64 monotónico por sala) se proyecta a
  `playback.seq` y `queue.seq` de BitChord (i64). El cliente BitChord descarta frames con
  `seq` no creciente — igual que la lógica Metrolist de revisiones.
- **Tokens**: el token de sesión de Metrolist (32 bytes hex) y el de BitChord (24 bytes hex,
  48 chars) comparten el mismo generador `generate_token()` del núcleo; se registran en
  `registry.sessions/active_tokens` idénticamente, de modo que reconnect (Metrolist) y
  rejoin (BitChord) usan el mismo mecanismo.

### 3.4 Normalización de códigos

- Generador unificado: alfabeto `1234567890QWERTYUPASDFGHJKZXCVBNM` (sin O, I, L — 31 chars),
  longitud 6 (BitChord) con prefijo de 2 chars reservado de metrolist opcional… NO: se fija
  **longitud 6 y alfabeto común** para compatibilidad total en ambas direcciones.
- Normalización en lookup: `to_upper + trim + descartar no-alfanuméricos + O→0, I→1, L→1`
  (regla BitChord, que es la más laxa) aplicada en TODOS los puntos de entrada de ambos
  protocolos. Metrolist ya normaliza a mayúsculas (`to_upper_simple`); se añade el mapeo
  O/I/L y el filtrado de separadores del código de BitChord.
- `MAX_ROOM_CODE_LENGTH` sigue siendo 10 para no romper el upstream; la validación adicional
  de longitud-6 se hace en el adaptador BitChord (`no_such_party` si la forma normalizada no
  coincide con ninguna sala).

## 4. Riesgos y mitigaciones

- **Feature negotiation de Metrolist**: `client_capabilities` sigue siendo el primer mensaje
  para sockets Metrolist; los sockets BitChord se marcan con `source="bitchord"` y el
  handshake JSON se considera equivalente a capabilities por defecto (compression off,
  features: request_id no). Se evita tocar `Server::handle_message` para BitChord: su flujo
  entra por `handle_bitchord_message` (JSON) que reutiliza `playback_action`/`join` vía una
  cola de traducción, no por el decodificador Protobuf.
- **Política UA**: BitChord llega con UAs de okhttp/Kotlin ("BitChord/…", "okhttp/4…") — la
  política por defecto (`allow` vacío = Allow) ya les deja pasar; añadimos chequeo explícito de
  que ningún patrón por defecto colisione, y documentado en `ua_policy.example.json` extendido.
- **redb**: las sesiones/tokens BitChord se persisten igual que las Metrolist (`Session` con
  `room_code`/`user_id`/`is_host`), el rejoin post-restart usa `RECONNECT_GRACE_PERIOD`.
- **Limpieza de salas vacías**: existente (`cleanup_empty_rooms_once`), aplicada a salas de
  ambos orígenes (una sala compartida es una sola sala).

## 5. Plan de verificación

1. `cargo test` del fork: tests originales de metroserver + tests nuevos de integración
   híbrida (sala compartida con un cliente Protobuf y otro JSON sincronizando play/pause/seek).
2. Test de humo HTTP: `/healthz` y `/api/time` responden JSON; `/ws/parties/{code}` valida
   Bearer y responde `welcome`.
3. Compilación estática musl del binario (verificado con `ldd` → "not a dynamic executable").
