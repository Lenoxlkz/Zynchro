# AGENTS.md — Zynchro

Guía técnica interna para agentes (humanos o IA) que trabajen en este
repositorio. Léela completa antes de tocar código. El README es el
documento público (inglés primero, español después) y quedó liviano:
qué es Zynchro, qué viene del proyecto original y qué se construyó
aquí, cómo conectar las apps, despliegue, ejecución y estado beta.
Este archivo guarda la memoria de *por qué* el código es como es: el
mapa del proyecto, la fusión de los tres protocolos, el detalle
técnico de cómo funciona, el inventario de pruebas y el registro de
correcciones con causa raíz. Si corriges algo nuevo, añádelo al
registro.

## Tabla de contenidos

1. [Qué es Zynchro](#qué-es-zynchro)
2. [Mapa del código](#mapa-del-código)
3. [Cómo se fusionaron los tres protocolos](#cómo-se-fusionaron-los-tres-protocolos)
4. [Cómo funciona (detalle)](#cómo-funciona-detalle)
5. [Inventario de pruebas (289 en verde)](#inventario-de-pruebas-289-en-verde)
6. [Registro de correcciones](#registro-de-correcciones-causa-raíz--arreglo--test)
7. [Despliegue (resumen operativo)](#despliegue-resumen-operativo)
8. [Convenciones](#convenciones)

## Qué es Zynchro

Servidor de salas de música compartidas en Rust (single static binary,
un solo puerto TCP). Habla **tres protocolos de cliente a la vez sobre un
mismo núcleo de salas**:

| App | Transporte | Puntos de entrada |
| --- | --- | --- |
| **Metrolist** | WebSocket binario Protobuf + gzip (`metroproto/`) | `/ws` (alias `/ws/` y `/` con upgrade) |
| **BitChord** | REST + WebSocket JSON (camelCase exacto) | `/healthz`, `/api/time`, `POST /api/parties`, `/join`, `/leave`, `GET /api/parties/{code}`, `/preview`, `GET /ws/parties/{code}` (Bearer o subprotocolo) |
| **Mochy** | REST + WebSocket JSON «listen 2gather» v1 | `/l2g/health`, `POST /l2g/rooms`, `GET /l2g/rooms/{code}`, `/l2g/rooms/{code}/ws` |

Base: fork de [MetrolistGroup/metroserver] (el núcleo `Server`/`Room`/
`RoomState` es suyo y sigue siendo la única fuente de verdad por sala).
Los adaptadores BitChord y Mochy se añadieron encima. Binario y crate:
`zynchro`.

## Mapa del código

```
src/
  main.rs        arranque: config, UA policy, store (redb), servidor
  server.rs      núcleo heredado de metroserver + RoomInner.bc / RoomInner.mochy
  rooms.rs       ciclo de vida de salas y join
  client.rs      socket cliente + flag is_bitchord/is_mochy + gancho de traducción
  lifecycle.rs   workers de fondo (limpieza, failover… + heartbeat BitChord 5 s)
  http.rs        despachador HTTP/WS: rutas Metrolist + BitChord + Mochy + /healthz
  codes.rs       códigos canónicos de 8 dígitos + alias de 6 (BitChord y Mochy) + normalización
  bitchord.rs    modelos wire JSON de BitChord (nombres de campo exactos)
  bitchord_api.rs  adaptador BitChord: REST, WS loop, controles nativos, heartbeat
  mochy_api.rs     adaptador Mochy: l2g REST, hello/welcome, barrera load→ready→start
  store.rs / persistencia  redb: sesiones, salas, migraciones
  websocket.rs   handshake/frames WS a mano (parse_header/unmask pub(crate))
metroproto/     listentogether.proto (esquema Protobuf de Metrolist)
tests/          16 suites de integración/paridad (ver inventario abajo)
docs/           technical-proposal.md (decisiones + mapeo)
deploy/vps/     zynchro.service (systemd, musl estático)
index.html + i18n.js + styles.css + deploy-guide.*   sitio de GitHub Pages (7 idiomas)
scripts/build_localized_pages.py   páginas /es /en /pt /id /ja /zh-Hans /zh-Hant
```

### Invariantes que no se rompen

1. **El núcleo manda**: toda mutación pasa por mensajes nativos del núcleo
   (`server.handle_message`); los adaptadores traducen, nunca inventan
   estado paralelo. La única excepción documentada es la extensión de sala
   (`RoomInner.bc` / `mochy`) que muta bajo la misma disciplina de bloqueo.
2. **Un código canónico por sala**: 8 **dígitos puros** (ronda 6) — el
   subconjunto universal de Metrolist (8 alfanuméricos). BitChord y Mochy
   también aceptan el alias de 6 formado por los primeros 6 caracteres
   (el input de Mochy filtra `Char::isDigit`); el resolvedor revierte el
   relleno «00» con que cualquiera de esas dos apps rellena a 8. La misma
   sala comparte el mismo código tal cual en las tres apps.
3. **Democracia híbrida (ronda 19)**: por defecto (`host_only_control`
   false) cualquier invitado —Metrolist, BitChord o Mochy— controla la
   reproducción directo con cualquier anfitrión. Con host-only, la pista
   pedida se **sugiere** según la cara del anfitrión (banner Metrolist,
   lista Mochy, rechazo visible BitChord) y el resto del control rebota.
   La moderación (kick/transfer/approve join y sugerencia/
   setHostOnlyControl/maxMembers) es siempre solo-anfitrión, y
   `host_sequence` solo lo mueve el anfitrión. Matriz completa en
   «Cómo funciona (detalle)».
4. **Traducción bidireccional completa**: cada mutación del núcleo se
   difunde en el formato nativo de cada socket (Protobuf+gzip /
   JSON-BitChord / JSON-Mochy). Un invitado de cada app debe ver la misma
   sala que los demás en tiempo real.
5. **`thumb`/`avatar` solo `https://`**: el `trackOf` de Mochy y su validación
   de hello rechazan esquemas no-https.

## Cómo se fusionaron los tres protocolos

- **Metrolist → núcleo**: es el protocolo nativo del fork; los otros dos
  adaptadores traducen hacia él. Sus mensajes son Envelope Protobuf con
  payload gzip (`wire.rs`).
- **BitChord**: sesión = token Bearer = token de sesión del núcleo
  (persistido en redb). Un ciclo WS por sala con frames JSON `welcome`/
  `state`(heartbeat 5 s)/`queue`/`members`/`activity`/`pong`/`error`/`bye`.
  Controles nativos (`setMaxMembers`, `roomLimits`, `setAutoplay`, `kick`,
  `setHostOnlyControl`) mutan la extensión de sala. Cola (ronda 18): el
  núcleo guarda solo upcoming y a BitChord se le comunica
  `items=[actual, …upcoming]` con `index/queueIndex=0` (sin actual:
  upcoming con −1), capa de 25 upcoming y `queueSeq` propio que solo
  avanza cuando cambia lo comunicado — es lo que el cliente real lee
  como «lo que viene tras el índice» (`PartyQueueReading.kt`,
  `PartySync.reconcileQueue`); su `setQueue` con historial+índice se
  traduce a upcoming tras el ancla y su `setTrack` (sin queue) no toca
  la cola. Historial/`previous` son la pérdida aceptada del modelo.
- **Mochy**: `hello` con `hostKey` reclama el asiento de anfitrión (rejoin
  de su sesión), `memberId` revive un asiento caído dentro de la gracia,
  `spectate` entra sin asiento. Autoplay = **barrera de tres frames**:
  `load` a los invitados → cada uno responde `ready` → el servidor emite
  `start` con `atServerMs` y todos arrancan a la vez (sin `start`, solo
  suena el anfitrión local). El `state` l2g toma el `at` de la barrera
  para que el cálculo de posición del cliente sea exacto.
- **Mixer**: una sala puede tener anfitrión Mochy con invitados Metrolist
  y BitChord a la vez (y viceversa). El banner de aprobación de joins del
  anfitrión Metrolist funciona igual para invitados de cualquier app; con
  anfitrión BitChord/Mochy los joins se auto-aprueban, también los que
  quedaron pendientes de una era Metrolist al pasar el anfitrión por
  transferencia/failover (ronda 19).

## Cómo funciona (detalle)

(Movida del README en la ronda 11 para mantenerlo liviano. El README público
explica qué viene del proyecto original y qué se construyó aquí; este es el
detalle técnico de cómo funciona el servidor.)

- **Un solo oído TCP** — un único punto de escucha (hyper 1.x con el
  despachador manual heredado de metroserver) sirve los tres adaptadores;
  el núcleo agnóstico de protocolo (`Server`/`Room`/`RoomState`) sigue
  siendo la única fuente de verdad por sala.
- **Metrolist** — `/ws` (con alias `/ws/` y `/` para URLs sin camino),
  Protobuf binario (`metroproto/`) con envelopes gzip.
- **BitChord** — REST (`/healthz`, `/api/time`, `POST /api/parties`,
  `/join`, `/leave`, `GET /api/parties/{code}` con Bearer, `/preview`) y
  `GET /ws/parties/{code}` autenticado con `Authorization: Bearer <token>`
  (o el subprotocolo `bitchord.token.<hex>` para navegadores). Frames JSON:
  `welcome`, `state` (también heartbeat de 5 s), `queue`, `members`,
  `activity`, `pong`, `error`, `bye`.
- **Mochy** — «listen 2gather» v1: `GET /l2g/health`, `POST /l2g/rooms`
  (crea → `{code, socket, hostKey}`), `GET /l2g/rooms/{code}` y
  `/l2g/rooms/{code}/ws` con frames
  `hello`/`welcome`/`members`/`state`/`suggest`/`play`/`ready`/`start`.
  El autoplay usa la **barrera de arranque** de Mochy: `load` a los
  invitados → cada uno responde `ready` → el servidor emite `start` con
  `atServerMs` y toda la sala arranca a la vez. Fidelidad ronda 20:
  `size` es cupo duro si la sala nació Mochy o su anfitrión lo fija con
  `settings{size}` (2–6, para todos los protocolos; sin retroactividad
  en salas de otro origen), `end` del anfitrión Mochy termina la sala
  para las tres caras, spectate recibe broadcasts sin asiento ni cupo,
  `pos` se retransmite con rate-limit de 125 ms, y la cola que el
  anfitrión Mochy anuncia con `next` entra en la cola del núcleo sin
  duplicar al publicar el play.
- **Traducción bidireccional** — cada mutación del núcleo se difunde en el
  formato nativo de cada socket — Protobuf+gzip a Metrolist, JSON camelCase
  a BitChord, JSON l2g a Mochy — y los controles de cualquier app mutan el
  núcleo compartido. Una sala puede mezclar anfitrión Mochy con invitados
  Metrolist y BitChord (y cualquier otra combinación).
- **Una sala, un código, tres caras** — Metrolist exige 8 caracteres
  alfanuméricos para entrar. BitChord y Mochy usan un alias de 6 dígitos
  —los primeros 6— que resuelve por prefijo único hacia la misma sala.
  Zynchro genera **códigos canónicos de 8 dígitos** y expone el valor
  completo en `fullCode`. El cross-join funciona **en ambos sentidos**: un
  código de 6 de BitChord o Mochy entra en Metrolist añadiendo `00` —el
  resolvedor trata el relleno como alias de la misma sala— y los primeros
  6 dígitos del código canónico sirven en BitChord y Mochy.
- **Democracia híbrida y matriz anfitrión × invitado × flag (ronda 19)**
  — el flag generalizado `host_only_control` (default **false** =
  democracia) vive en la extensión de sala y se respeta cross-protocolo
  sea quien sea el anfitrión, sobreviviendo a transferencia/failover.
  Activación por cara: **BitChord** tiene la vía nativa
  (`setHostOnlyControl`/`roomLimits`, toggle «Solo yo controlo la
  música»); **Metrolist** no tiene campo en el proto (su toggle de
  aprobación automática de sugerencias es otra cosa) y **Mochy** no
  tiene toggle nativo conocido — acepta la extensión
  `settings{hostOnlyControl}` del anfitrión y expone el flag en
  `welcome`/`members`. Sin vía nativa, el flag llega puesto de una era
  BitChord o no se activa: en democracia todo invitado controla directo.
  Control directo del invitado (play/pause/seek, cambio de pista, cola):

  | Anfitrión \\ Invitado | Metrolist | BitChord | Mochy |
  | --- | --- | --- | --- |
  | **Metrolist, democracia** | directo | directo (anti-eco ronda 16) | directo, sin barrera |
  | **Metrolist, host-only** | sugiere → banner | setTrack/queueAdd/next sugiere → banner; resto `host_only` | play sugiere → banner; state `not_host` |
  | **BitChord, democracia** | directo | directo | directo, sin barrera |
  | **BitChord, host-only** | sugiere → rechazo visible | `host_only` | play sugiere → rechazo visible; state `not_host` |
  | **Mochy, democracia** | directo | directo | directo, con barrera |
  | **Mochy, host-only** | sugiere → lista | `host_only` | play sugiere → lista; state `not_host` |

  Sugerencia explícita (`suggest_track`/`suggest`): con anfitrión
  Metrolist va a su banner (su toggle decide), con Mochy a su lista
  `suggestions` (decide con play/`unsuggest`), con BitChord se
  auto-aprueba a la cola en democracia o se rechaza en host-only —
  nunca agujero negro — y el autor recibe el aviso traducido a su cara
  (Protobuf / `activity suggestionApproved` o `error
  suggestion_rejected` en BitChord / `suggestion{status:approved}` o
  `error suggestion_rejected` en Mochy), con lista/estado refrescados
  en approve/reject normal e idempotente. Joins y sugerencias
  pendientes al pasar el anfitrión a BitChord/Mochy por
  transferencia/failover/leave/expiración/reclaim se resuelven en el
  acto (join auto-aprobado o rechazo si llena; sugerencia según la
  cara nueva y el flag), no quedan atascados. La barrera
  `load→ready→start` es solo de la cara Mochy con anfitrión Mochy
  (quien disparó el play no se espera a sí mismo). `host_sequence`
  solo lo mueve el anfitrión: el invitado en democracia no envenena la
  sala. Moderación siempre solo-anfitrión.
- **Sesiones/tokens unificados** — los Bearer de BitChord son los tokens
  de sesión del núcleo; persisten en `redb` y valen para reconnect y
  rejoin (BitChord/Mochy vía `memberId`).

## Inventario de pruebas (289 en verde)

`cargo test --all` — CI ejecuta además `fmt --check`, `clippy -D warnings`,
la suite completa y un smoke de Docker (`/healthz` con `PORT` inyectado)
en cada push.

| Suite | Tests | Cubre |
| --- | --- | --- |
| `store_tests` | 22 | persistencia redb, migraciones, formatos legacy |
| `parity_protocol` | 15 | paridad del códec wire (envelopes gzip, campos protobuf) |
| `parity_rooms_playback` | 30 | paridad de salas/reproducción, saltos `Step(±1)` |
| `parity_lifecycle_sync` | 29 | reconexiones, failover, limpieza, formatos de código |
| `server_smoke` | 30 | flujos Metrolist end-to-end, aliases de handshake `/`, `/ws/` |
| `bridge_integration` | 12 | REST BitChord, auth, sala compartida bidireccional, alias 6↔8, sugerencias cross-protocol |
| `mochy_integration` | 8 |
| `e2e_matrix` | 10 |
| `adversarial` | 22 |
| `playback_e2e` | 11 |
| `loop_regression` | 2 | l2g v1 completo: health/crear/hello/sugerencias/barrera/relay next/resume |
| `bitchord_native_controls` | 7 | controles nativos BitChord + bloqueo host-only |
| `security_batch1` | 5 | ronda 17: deadlock re-sugerir, kick solo-host, suplantación BC/Mochy, TTL REST + límite por fuente, cuerpo HTTP con cota |
| `bitchord_queue_upcoming` | 7 | ronda 18: contrato [actual, …upcoming], setQueue con historial, duplicados/fromAutoplay, remove/clear/move upcoming, hostOnly sin bypass, host Mochy directo |
| `democracy_suggestions` | 6 | ronda 19: invitado Metrolist democracia/host-only, host_sequence envenenado, sugerencia a anfitrión BitChord con ambos flags, avisos a autores BitChord/Mochy, failover con join+sugerencia pendientes |
| `mochy_fidelity` | 8 | ronda 20: play/barrera con generación, size cupo+settings, end cross-protocolo, spectate/pos/asientos/kick, next+cola núcleo, burst, hello-timeout |
| `ronda21_persistencia_limites` | 7 | ronda 21: reinicio conserva extensiones y pausa sala sonando, sala vieja defaults, límite alias 3/10 min + reset, lead 350/pausa inmediata, gracia BitChord 45 s, rate-limit frames |
| unitarias en crate | 57 | códigos, wire, modelos, timer idle JSON, cola JSON bytes/desalojo/aborto, limitador deslizante |
| `docker` (job CI) | — | construye la imagen y comprueba `/healthz` con `PORT` inyectado |

## Registro de correcciones (causa raíz → arreglo → test)

Orden cronológico de las rondas de trabajo. Las 8 primeras fueron fixes
de campo, cada uno verificado contra el código fuente de la app cliente
correspondiente antes de implementarse; desde la novena, renovación y
limpieza de documentación.

1. **Códigos compartidos 8↔6** — Metrolist exige 8 caracteres; BitChord y
   Mochy aceptan el alias de 6 dígitos: canónico de 8 + alias de 6 por
   prefijo; `fullCode` en preview/party. El cross-join quedó bidireccional
   con el truco «00»: un código de 6 de BitChord o Mochy entra en Metrolist
   tecleándolo con «00» añadidos (el
   resolvedor revierte el relleno cuando no existe sala exacta); el
   constructor de 8 dígitos puros de la ronda 6 lo hizo universal para
   las tres apps. Nota histórica: se propuso a BitChord ampliar su input
   a 8 celdas y el autor no la atendió — se retiró la propuesta
   (`docs/upstream-bitchord-8-digits.md`, eliminada) porque el truco «00»
   la vuelve innecesaria.
2. **Heartbeat `state` caminaba atrás** — reenviaba el par posición/ancla
   obsoleto; el cliente (`want = positionMs + (serverNow - anchorMs)`)
   retrocedía el playhead de forma audible cada 5 s. Ahora ancla la
   posición viva al `serverMs` del propio frame.
3. **Reconnect BitChord atascado en «Reconectando…»** — respondíamos 401
   *antes* del upgrade y el cliente solo sale del estado con un frame
   JSON `error`/`bye`. El upgrade acepta token de sesión en la gracia de
   15 min y completa el `reconnect` (con `welcome`), o manda `error
   bad_token` y cierra.
4. **`setHostOnlyControl` rebotaba** («Unknown action») — ahora control
   nativo host-only que voltea el flag y difunde `members`, como el Go.
5. **La música paraba al final de cada canción** — BitChord publica el
   avance como `setTrack` con `isPlaying:true` y el núcleo Metrolist
   siempre pausa en `change_track`: el adaptador encadena un `PLAY` de
   seguimiento con la posición del frame.
6. **Inundación `stale_track` con anfitrión Metrolist + invitado
   BitChord** — su app anfitriona no puede adoptar un cambio de pista de
   terceros, así que su trackId divergía y el núcleo rechazaba cada `PLAY`
   periódico. Los controles de invitado pasan a ser **sugerencias** al
   anfitrión (invariante 3).
7. **Join pendiente de verdad con anfitrión Metrolist** — el `POST /join`
   de BitChord quedaba auto-aprobado y el approve posterior rebotaba; el
   `POST` ahora espera la decisión (long-poll 15 s), el reingreso reutiliza
   el `userId` y reemplaza el asiento muerto (sin duplicados).
8. **Dígitos puros y `socket` absoluta (Mochy)** — su input filtra
   `Char::isDigit` (teclado numérico) y su `Request.Builder().url(...)`
   de OkHttp crashea con una ruta relativa: `generate_code()` emite 8
   dígitos puros y `socket` sale como URL absoluta derivada del `Host`
   (con `x-forwarded-proto` tras proxy de confianza).
9. **Nombre real, carátula y autoplay en Mochy** — el POST `/l2g/rooms`
   no lleva `name` (el usuario nacía «Host»): el `hello` reescribe el
   username tras reclamar el asiento; `thumb`/`album` viajan en `play` →
   `TrackInfo` y salen en `welcome`/`state`/`load`; autoplay = barrera
   `load→ready→start` completa (ver arriba).
10. **Barrera afinada (el «retraso de ~2 s»)** — tres capas: (a) el
    resume tras pausa disparaba un `load` completo aunque la pista ya
    estaba cargada en todos → ahora `start` directo sin `load`; (b) el
    anticipo de 700 ms no sirve sin invitados → sala de solo anfitrión
    arranca con lead 0; (c) sondeo de `ready` de 120 ms → 50 ms. Además:
    una pausa cancela la barrera en curso (un `start` tardío dejaría
    sonando a quien ya cargó), el `next` del anfitrión se retransmite a
    los invitados para que su preloader caliente la siguiente pista, y el
    `leave` limpia el pendiente de la barrera y el avatar.
11. **README liviano (ronda 11)** — el README público pasó a explicar
    qué viene del proyecto original (la arquitectura del backend de
    metroserver, como ejemplo de comprensión) y qué se construyó aquí
    (motor propio con modelo normalizado, los lados BitChord y Mochy, la
    traducción bidireccional, la familia de códigos); Table of contents,
    How it works y Test suite se mudaron a este archivo («Cómo funciona
    (detalle)» arriba, inventario de pruebas más abajo). El badge
    «199 passed» del README ahora enlaza aquí. Frases como «Based on the
    source of metroserver (fork)…» desaparecieron: el origen quedó
    descrito como ejemplo de arquitectura, no como base de
    funcionamiento.
27. **Límites, orden y RTT (ronda 26, pendientes menores)** — joins
    pendientes con TTL de 5 min: barrido cada 5 s con rechazo visible
    en la cara del solicitante (join_rejected/bye/error), token
    revocado y hueco liberado; antes un anfitrión que nunca decidía
    dejaba el pendiente y su token indexado para siempre. Orden de
    enqueue monotónico: heartbeat BitChord con `try_lock` del
    sync_gate (tick contendido se salta; el broadcast de la mutación
    ya lleva el estado nuevo) y snapshot+encolado bajo el mismo
    `inner.read()` en heartbeat/sync/syncQueue/notify y broadcasts
    Mochy (members/suggestions/state/next) — un estado viejo ya no
    puede encolarse detrás del nuevo. Cota HTTP plana: 2048
    conexiones aceptadas, 1024 peticiones en curso y 64 por fuente
    real (resuelta con proxies de confianza; tras proxy compartido
    sin TRUSTED_PROXY_CIDRS la fuente es el proxy, documentado).
    RTT BitChord/Mochy de verdad: ping WS del servidor cada 30 s y
    pong registrado en `rtt_ms` (antes 0: deputy los trataba como
    desconocidos y la compensación de tránsito era nula).
    Suite: 289 (sin tests nuevos; la cobertura existente ejercita
    heartbeat/sync/broadcasts y joins pendientes).
26. **BitChord: rutas, CORS, frames y activity (ronda 25, pendientes
    menores)** — rutas del Go que faltaban: `POST /api/presence`
    (validación/orden/Origin como el Go, rate-limit 20/min; Android
    lo trae deshabilitado y al oficial, sirve a web/PC),
    `GET /api/stats/live` (+ACAO `*`, cache 15 s; conteos al leer en
    vez de sweep), `badge.svg` shields, y `GET /invite/{code}`
    landing HTML 200/404/400 con deep link intent/scheme y
    `?server=` (el enlace real de compartir con servidor custom;
    acepta 6 y 8). CORS como el Go con `JAM_ALLOWED_ORIGINS` (CSV
    exacto, vacío = ningún browser, nunca `*` por defecto),
    preflight 204/403, WS cross-origin solo si está listado
    (same-host sigue pasando); `JAM_PUBLIC_ORIGIN`,
    `JAM_PRESENCE_INTERVAL_SEC` y `JAM_WEBSOCKET_MAX_BYTES`
    documentadas en README. Frames: parseo tolerante por campo con
    truncado float64 como el Go (un tipo erróneo es ausente, no
    mata el frame), `clientMs` eco tal cual, JSON malformado =
    error `bad_frame` visible con socket vivo (desviación deliberada
    del Go que desconecta; `null` ignorado como allí), cap BC
    128 KiB por defecto (el setQueue con historial largo supera los
    16 KiB del Go y allí desconecta; verificado contra el cliente).
    Códigos de error del Go: invalid_track/no_tracks/no_upcoming/
    invalid_move/start_of_queue/invalid_capacity/party_too_small/
    invalid_autoplay/invalid_member, orden host/capacidad de kick y
    setMaxMembers, acción ausente = unknown_action. Activity en
    todo éxito (kick/setMaxMembers/setAutoplay/setHostOnlyControl
    incluidos) con detalle Go (título/conteo), setAutoplay difunde
    state+activity y toca updatedBy solo si cambia. Presupuestos
    token-bucket por miembro quedan como están (sliding por socket
    con un error por ventana: desviación benigna documentada).
    Tests: 1 unitaria nueva + frames tolerantes. Suite: 288→289.
25. **BitChord: identidad, atribución y validación (ronda 24,
    pendientes menores)** — metas reales por miembro persistidas en
    redb: `memberId` aleatorio 16 hex por membresía (antes hash
    determinista del userId, igual en todas las salas), `avatarUrl`
    conservado y comunicado (antes se descartaba al crear el cliente
    REST), nombre BC hasta 80, `joinedAtMs`/`lastSeenMs`/
    `createdAtMs` reales (antes fabricados desde last_update).
    Atribución como el Go: `updatedBy` = memberId de quien tocó
    playback/cola, `startedBy`/`startedByName` solo al elegir pista
    y con snapshot que sobrevive a la salida; nulos explícitos en
    track/updatedBy/startedBy/avatarUrl. Validación create/join como
    el `Validate` del Go: userId/deviceId obligatorios 1–128,
    displayName trim 1–80 con rechazo (no truncado silencioso a 50),
    avatar vacío = ausente, maxMembers validado también en join,
    decode+validación antes de resolver la sala, mensajes por campo.
    `userId` de create preservado como el Go. Rejoin actualiza
    nombre/avatar/device; token válido no se deniega por userId
    cambiado. Preview reporta el cupo efectivo (antes 100 fijo).
    Desviación que queda: la clave de rejoin sigue siendo
    token+asiento (no deviceId+token del Go); deviceId se valida y
    guarda. Tests: 2 unitarias nuevas. Suite: 286→288.
24. **Mochy: speed cross-protocolo y restos (ronda 23, pendientes
    menores)** — la speed del anfitrión Mochy vive en el núcleo
    (`RoomState.speed`, persistida y adoptada desde la extensión en
    bases viejas): la posición viva extrapola con ella para las tres
    caras, así cada sync/heartbeat de Metrolist/BitChord lleva la
    posición correcta aunque esos clientes reproduzcan a 1× entre
    correcciones (pérdida documentada en README; sin re-anclajes
    periódicos audibles). Solo el anfitrión fija speed (antes un
    invitado en democracia podía y sobrevivía a todo); si controla
    una cara sin speed, la sala vuelve a 1× tras su acción.
    `unsuggest` pelado sigue siendo rechazo, pero el autor ya puede
    retirar su propia sugerencia. Restos: password saneada igual en
    create/settings/hello/restore; nombre hello/create a 32 y vacío
    ya no da 503 engañoso; `X-Room-Password` incorrecta en GET info →
    401 (ausente responde como siempre: primero se lee
    needsPassword); claim de host fallido = error visible, no welcome
    Host falso; seats/pos solo en roomBased (soltar asiento y pos
    incluidos; apagar el modo limpia asientos/posiciones); next
    rancio no se reanuncia tras vaciado/cambio ajeno (anuncio del
    host vs cabeza de cola distinguidos y persistidos, next
    restaurado re-limpio); sidecars isrc/artistas acotados a 128 en
    vivo; artistas con coma sin pérdida vía sidecar (solo si el join
    coincide con el artista del núcleo; split por ", "); ISRC
    normalizado a 12 alfanuméricos o descartado; thumb/avatar https
    con host real; `durationMs` ausente si se desconoce (no 0).
    Segundo hello ya estaba resuelto en ronda 20 (verificado).
    Tests: 1 unitaria nueva + speed en la de posición viva.
    Suite: 285→286.
23. **Restos del núcleo (ronda 22, pendientes menores)** — IDs
    `user_`/`sug_` con 128 bits aleatorios en hex (antes timestamp +
    13 bits: adivinables y con colisión que sobrescribía sugerencias);
    aprobar una sugerencia ya sonando/en cola es idempotente aunque la
    cola esté llena (antes `queue_full` dejaba el banner vivo);
    una feature de capabilities >64 bytes se ignora como las
    desconocidas en vez de tumbar la negociación; barrido de sesiones
    cada 10 s (antes 60) acorde a las gracias nativas cortas; drift de
    ping con posición capada a duración y deriva plausible ≤30 s;
    `wall_ms` lee el reloj de protocolo monotónico anclado (saltos NTP
    ya no expiran sesiones ni disparan failover; la restauración sigue
    comparando contra pared al arrancar); frames texto en Metrolist y
    binarios en las caras JSON se mantienen como tolerancia intencional
    verificada (hay tests de paridad que los ejercen; rechazarlos
    arriesga un cliente real por pura conformancia); receipts de User-Agent del
    store acotados (el canal de comandos espera reply en cada llamada,
    así que su cola ya está acotada por concurrencia); encoder
    `buffer_wait` muerto retirado (el mensaje queda en el proto por
    compatibilidad; nadie lo emitía, tampoco upstream). Tests: 2
    unitarias nuevas (IDs sin colisión, approve idempotente con cola
    llena) + expectativas de feature larga e IDs actualizadas.
    Suite: 283→285.
22. **Persistencia, límites, reloj y backpressure (ronda 21, sub-lote
    D)** — decisiones: las extensiones BitChord/Mochy persisten en redb
    (password y hostKey Mochy incluidos, decisión expresa; nunca en
    logs), el límite de alias es por fuente, el lead es común y la sala
    sonando se restaura en pausa. Causas y arreglos: (a) las extensiones
    vivían solo en memoria — un reinicio perdía hostOnlyControl,
    maxMembers, autoplay, played_ids/queue_seq y, en Mochy, password,
    hostKey, size/size_cap, roomBased, asientos, next, ISRC y speed:
    formato versionado `version: 1` en JSON dentro de
    `Metadata.extensions` (tag 11) y cara de sesión en tag 7; bases
    viejas sin tags restauran defaults, la restauración sanea/clampa
    todo valor y no persisten barrera, posiciones, espectadores ni
    avatares; (b) el alias de 6 no tenía rate-limit (enumerable): 3
    fallos por fuente en ventana deslizante de 10 min bloquean el
    alias con `rate_limited`/429 en preview/join BitChord, GET/hello
    Mochy y join Metrolist con relleno «00»; el éxito por alias resetea,
    el código completo de 8 y las credenciales válidas (token,
    memberId, hostKey) no cuentan ni se bloquean, y los intentos ya
    bloqueados no extienden la ventana. Riesgo aceptado: NAT compartida
    puede bloquear a terceros tras 3 fallos — la salida es el código
    completo, una credencial válida o esperar la ventana; preview+join
    fallidos cuentan como intentos separados; (c) `BC_PLAY_LEAD_MS`
    existía sin usarse y cada cara re-anclaba a `now`: lead común de
    350 ms en play/seek/change/step con ancla `(posición objetivo,
    now+350)` comunicada igual a las tres caras, pausa inmediata sin
    lead, barrera Mochy sin duplicar (700 ms con invitados Mochy,
    350 ms con invitados de otro protocolo, 0 en solitario) y heartbeat
    BitChord que no camina atrás; hasta el ancla la posición viva es la
    objetivo sostenida, no rebobinada; (d) gracias unificadas de 15 min
    frente a las nativas:

    | Cara / rol | Gracia |
    | --- | --- |
    | BitChord (socket conectado) | 45 s |
    | Mochy invitado (socket conectado) | 30 s |
    | Mochy anfitrión/dueño en failover | 60 s |
    | Núcleo/Metrolist y asiento REST sin socket | 15 min |

    Solo aplican si el socket llegó a conectarse por esa cara (el
    asiento REST que nunca abrió WS conserva la gracia del núcleo como
    ventana de claim); el failover sigue a los 30 s y la gracia larga
    del dueño solo conserva el derecho a reclamar; (e) backpressure
    JSON con pérdida silenciosa, `queued_bytes` que crecía sin restar
    al pop y drenaje de hasta 256 × WRITE_TIMEOUT: cola común con
    bytes contados y pop que resta, efímeros (`pos`/`pong`) descartados
    sin cerrar, críticos que desalojan superseded y, si ni así caben,
    abortan al consumidor lento para resincronizar; drenaje con un
    solo deadline por lote y salida ante error de escritura;
    rate-limit BitChord 30 frames/s y 25 controles/s (paridad Go) y
    controles Mochy 25/s sobre su burst 80/5 s, con un único error
    `rate_limited` por ventana; (f) reloj: PAUSE compensa el tránsito
    como PLAY/SEEK, `captured_at` futuro/con revisión vieja/anterior a
    la última mutación no compensa y el techo bajó de 30 s a 5 s, la
    posición viva se capa a la duración conocida y la sala que estaba
    sonando se restaura **en pausa en la posición guardada** (capada a
    duración) en vez de saltar el downtime — reanudar exige play
    explícito; (g) opcionales que entraron fácil: reserva atómica del
    alias al crear (candidato e inserción bajo el mismo
    `registry.write()`), backoff exponencial en accept ante
    EMFILE/ENFILE sin matar el servidor y limpieza de sesión expirada
    que no desindexa un reconnect posterior con el mismo token. Tests:
    `tests/ronda21_persistencia_limites.rs` (7) + 3 unitarias de
    cola/limitador; expectativas ajustadas en paridad (PAUSE compensa
    100+RTT/2, drift válido dentro de la ventana del lead). Suite:
    273→283. Fuera de alcance: nada del lote D quedó fuera; la
    expiración de ventana de alias no se testea con espera real (10 min)
    y el backoff de accept no tiene test E2E de EMFILE. Riesgos de
    campo: asientos BitChord/Mochy expiran mucho antes que antes
    (45/30/60 s frente a 15 min) — un cliente que tarde más en volver
    pierde el asiento; clientes que extrapolen el ancla futura como
    rebobinado verán la objetivo sostenida hasta el ancla; la sala
    restaurada en pausa exige que alguien pulse play tras un reinicio.
21. **Fidelidad Mochy (ronda 20, sub-lote C)** — decisiones: barrera
    solo Mochy, spectate/pos de verdad, cola del anfitrión Mochy
    también en el núcleo, `size` cupo duro solo si la sala nació Mochy
    o su anfitrión lo fija con settings (sin capar retroactivamente
    salas de otro origen; reducir no expulsa), `end` termina para
    todos. Causas y arreglos: (a) `play` perdía `positionMs`
    (change_track ponía 0) y un yt nulo/inválido daba error Protobuf
    invisible disparando load/start de la pista vieja: cleanTrack
    valida antes de tocar núcleo/barrera, error JSON `bad_track`, y
    change_track Mochy/BitChord honra la posición; (b) la barrera se
    esperaba dentro del socket del anfitrión (pausa/ping bloqueados
    hasta 6 s), sin generación (start tardío resucitaba pausa/cambio
    cross-protocolo) y una desconexión esperaba al techo: ahora corre
    en tarea con generación+rev — ready de rev vieja ignorado, pausa/
    cambio de cualquier protocolo la cancela, desconexión recalcula
    en 25 ms, y el cierre difunde start+state a Mochy, PLAY a
    Metrolist y state+queue a BitChord; (c) `size` no capaba (sala
    size 2 admitía 100): cupo efectivo = menor de maxMembers BitChord
    y size Mochy con `size_cap`, `room_full` visible en las tres
    caras, settings size/roomBased/hostOnlyControl/password aplicado
    y difundido con frame `settings`; (d) `end` solo expulsaba Mochy:
    bye traducido a cada cara (espectadores incluidos) + cierre de
    sala del núcleo; (e) state sin rev/speed/waiting reales, heartbeat
    del anfitrión convertido en start y `at` obsoleto cross-protocolo:
    rev del núcleo, speed validada (0.25–4) respetada en la posición
    viva, waiting de la barrera, heartbeat coherente sin start ni
    rev+, posición re-anclada a now; (f) `next` sin cleanTrack ni
    guardar ni precarga cross-protocolo: limpio, guardado, en welcome,
    precarga desde la cabeza de la cola del núcleo tras controles de
    otro protocolo; (g) spectate sin broadcasts y `pos` en error
    unknown en ráfaga: espectador registrado (members/state/load/
    start/suggestions/next/settings, frames suyos error `spectator`,
    sin asiento ni cupo) y pos validado con rate-limit 125 ms, en
    members/welcome; (h) asientos duplicados/zombis, kick sin bye,
    members sin avatar/handle, suggest sin album/thumb/isrc: moverse
    libera el anterior, propio asiento ok, limpieza en leave/kick/
    expiración, bye+cierre al expulsado Mochy sea quien sea el
    anfitrión, avatar solo https y handle saneado en members/welcome,
    isrc conservado en modelo/persistencia (sidecar como fromAutoplay)
    y reinyectado tras el protobuf; (i) errores del núcleo invisibles,
    burst/hello-timeout sin aplicar y cola de salida que perdía el
    start en silencio: errores traducidos a JSON (kick/transfer/
    suggest/play/state), BurstLimit 80/5 s y hello en 10 s aplicados,
    frame crítico desaloja superseded o cierra para resincronizar;
    (j) lo que el anfitrión encolaba local no entraba en el núcleo:
    `next` entra como queue_add insert-next sin duplicar si ya es
    cabeza/actual, una sugerencia anunciada por next o publicada por
    play queda aprobada con aviso, y `approve`/`unsuggest{approved}`
    aprueba a la cola del núcleo. Tests: `tests/mochy_fidelity.rs`
    (8) + unitaria de cola de salida; el test de suplantación ronda 17
    pasó a size 6 (los desconectados en gracia ocupan cupo). Suite:
    264→273. Fuera de alcance: persistencia de la extensión Mochy en
    redb (size/hostKey/asientos se pierden al reiniciar, como el resto
    de extensiones), speed no se traduce a Metrolist/BitChord (su
    posición viva asume 1.0), y el `unsuggest` pelado sigue siendo
    rechazo — la aprobación real del cliente se detecta por next/play
    o marca explícita, porque el frame solo no distingue aprobar de
    descartar. Riesgos de campo: un size pequeño con invitados en
    gracia bloquea joins hasta que expiren; el heartbeat se reconoce
    por posición coherente (±2.5 s) o rev vigente, un seek pequeño del
    anfitrión dentro de esa ventana se trata como heartbeat.
20. **Democracia híbrida + sugerencias cross-protocolo (ronda 19,
    sub-lote B de fidelidad)** — decisión: democracia también para
    Metrolist, auto-aprobar sugerencias con anfitrión BitChord solo si
    «Solo yo controlo» está desactivada, barrera solo Mochy. Causas y
    arreglos: (a) el núcleo ya dejaba controlar al invitado Metrolist en
    democracia pero el adaptador BitChord desviaba setTrack/queueAdd/
    next a sugerencia con anfitrión Metrolist siempre y el invitado
    Mochy no controlaba nunca: ahora la matriz anfitrión × invitado ×
    flag (ver detalle) manda — democracia directo para los tres, con el
    anti-eco de la ronda 16 también en la vía directa BitChord→Metrolist
    (el eco de fin de canción no re-suena); en host-only la pista pedida
    se sugiere según la cara del anfitrión y el resto rebota
    (`host_only`/`not_host`); la barrera Mochy solo corre con anfitrión
    Mochy y no espera a quien disparó el play; (b) `host_sequence` lo
    movía cualquier invitado (u64::MAX dejaba al anfitrión en
    `stale_action`): solo el anfitrión lo mueve, el del invitado se
    ignora; `track_revision` ya se actualizaba en change/skip (ronda 18)
    y queda cubierto tras skip de invitado; (c) sugerencia a anfitrión
    BitChord era agujero negro (Protobuf descartado): democracia la
    auto-aprueba a la cola con aviso `approved` al autor, host-only la
    rechaza con aviso visible, también al voltear el flag con
    pendientes de otra era; (d) avisos approved/rejected a autores
    BitChord/Mochy salían Protobuf y se perdían: traducidos a su cara,
    y approve/reject (normal e idempotente) refresca lista Mochy +
    estado Mochy/BitChord en el acto; (e) joins/sugerencias previos al
    pasar el anfitrión a BitChord/Mochy por failover/transferencia/
    leave/expiración/reclaim quedaban atascados (se les enviaba el
    banner Protobuf): se resuelven en el acto según la cara nueva y el
    flag. Activación del flag: nativa solo en BitChord
    (`setHostOnlyControl`); Metrolist sin campo en el proto, Mochy con
    extensión `settings{hostOnlyControl}` — el flag se respeta
    cross-protocolo y sobrevive al cambio de anfitrión. Tests:
    `tests/democracy_suggestions.rs` (6) + bridge/e2e/loop/mochy
    actualizados a la matriz. Suite: 258→264. Riesgos de campo: en
    democracia un cambio de pista de invitado BitChord/Mochy llega al
    anfitrión Metrolist como `change_track` de tercero — si su app no lo
    adopta, su PLAY periódico puede rebotar `stale_track` hasta que
    resincronice; es el precio de la democracia pedida y el host-only
    (vía BitChord) lo evita volviendo a sugerencias. El aviso
    `activity suggestionApproved` de BitChord y el frame
    `suggestion{status}` de Mochy son extensiones: si la app los ignora,
    la cola/lista refrescada sigue siendo la señal visible.
19. **Cola BitChord upcoming coherente (ronda 18, sub-lote A de
    fidelidad)** — verificado contra el cliente real (TeamBitChord/
    BitChord: `PartySync.publish` manda `setQueue` con
    historial+actual+upcoming e índice solo si difiere, y luego
    `setTrack` con solo track+positionMs+isPlaying; `next`/`previous`
    sin llamadores; play/pause siempre con positionMs) y el Go
    (`AddUpcoming`/`RemoveUpcoming`/`ClearUpcoming`/`MoveUpcoming`/
    `Step`). Causas y arreglos: (a) `setTrack` ponía `replace_queue`
    con el `queue` del frame — vacío en campo — y borraba la upcoming
    en cada cambio: ya no toca la cola, se apoya en el `setQueue`
    previo; (b) la cola comunicada era la upcoming pelada con
    `queueIndex` buscado dentro (casi siempre −1 sonando): ahora
    `items=[actual, …upcoming]`, índice 0, `queueLength` coherente,
    capa 25 y `queueSeq` propio (antes fusionado con la revisión: el
    cliente pedía `syncQueue` tras cada play); (c) `setQueue` guardaba
    el historial entero como upcoming: se traduce a lo posterior al
    ancla (índice del emisor si nombra la actual, copia más cercana si
    no, índice del emisor si la actual no está — salto con setTrack
    detrás), vacío aceptado; (d) sin opcionales, setTrack/next/
    previous quedan sonando como el Go, setTrack pausado conserva
    positionMs (SEEK encadenado) y play/pause sin positionMs usan la
    posición viva, no 0; (e) `queueAdd` en lote invertía el orden
    (extras antes que la primera; playNext en cascada también) y el
    núcleo rechazaba duplicados: un solo sync_queue en orden,
    duplicados manuales permitidos también en el núcleo (la
    deduplicación queda en sugerencias), duplicados `fromAutoplay`
    filtrados como el Go y el nivel viaja en ambas direcciones
    (`TrackInfo.from_autoplay`, fuera del protobuf; una cola reescrita
    desde Metrolist/Mochy lo pierde); (f) remove borraba todas las
    copias incluida una futura de la actual: solo upcoming, una copia
    (la indicada por índice comunicado o la primera por videoId),
    `not_found` visible si solo suena; clear/move solo upcoming con
    índices comunicados validados; `skip_next` del núcleo consume la
    cabeza upcoming (antes dejaba el destino dentro de la cola) y
    `skip_prev` rebota `end_of_queue` — sin historial no hay previous,
    pérdida aceptada del modelo upcoming; (g) bypass de
    `hostOnlyControl` en queueMove/setAutoplay/ruta de sugerencia
    cerrado con gate MayControl antes de traducir; (h)
    `suggest_to_metro_host` trataba al anfitrión Mochy como Metrolist:
    el invitado BitChord encola/cambia directo según MayControl.
    Tests: `tests/bitchord_queue_upcoming.rs` (7) + paridad/bridge/
    smoke actualizados (orden exacto sin sort, Step→upcoming,
    duplicados). Suite: 251→258. Riesgos de campo: un `setQueue` de
    invitado BitChord con anfitrión Metrolist sigue aplicando directo
    (la democracia cross-protocolo es el lote B); repetir la actual
    vía setTrack BitChord conserva su copia upcoming, pero el avance
    a una copia duplicada con el mismo id es ambiguo en el protocolo
    (el cliente publica seek, no setTrack) y se resuelve por
    setQueue/next.
18. **Seguridad y disponibilidad, lote 1 (ronda 17)** — auditoría crítica
    completa contra los tres repos base; este lote cierra los fallos del
    servidor entero, sin tocar fidelidad fina: (a) deadlock al re-sugerir
    una pista ya en cola/sonando (`deliver_notice` bajo `inner.write()`,
    parking_lot no reentrante) — el aviso idempotente de la ronda 12 se
    recoge dentro del lock y se entrega fuera; (b) `kick` BitChord solo
    anfitrión (`host_only`; antes se enrutaba como el host y cualquier
    invitado expulsaba a cualquiera) con `bye{kicked}` y cierre WS bien
    formado al expulsado; (c) rejoin BitChord exige Bearer token del
    asiento (`401 rejoin_denied` sin mutar, como el Go) y el preview sin
    auth ya no expone `userId`/`memberId` (solo displayName/avatarUrl/
    isHost); (d) Mochy conserva reingreso cómodo acotado: `memberId`
    solo revive invitados desconectados, nunca al anfitrión ni a una
    sesión viva, y el `hostKey` rota en todo cambio de anfitrión
    (transfer/failover/leave/expiración) con frame `host{hostKey}` al
    nuevo anfitrión Mochy — la clave vieja deja de servir; (e) busy-loop
    de los sockets JSON a los 30 s (`next_ping` inmutable): el timer solo
    depende del deadline de idle; (f) asientos REST BitChord sin socket
    expiran a los 120 s (`REST_SEAT_TTL`, leave del núcleo) y los
    pseudo-clientes REST heredan la fuente real, así el límite de
    creación de salas por fuente (10/min) aplica también a BitChord y
    Mochy; (g) cuerpo HTTP con cota en streaming (Content-Length y
    chunked cortan al superar 16 KiB, sin colectar entero antes del
    413). Regresiones en `tests/security_batch1.rs` (5) + unitaria del
    timer; el test de reingreso por userId pasó a reingreso con token.
    Suite: 245→251. Pendiente de lotes siguientes: democracia Metrolist,
    cola upcoming coherente, sugerencias cross-protocolo, persistencia
    de extensiones bc/mochy, límite de intentos de join, lead 350 ms.
17. **Bucle infinito de reproducción: eco de fin de canción BitChord reinyectado como sugerencia (ronda 16)**
    — síntoma de campo: con anfitrión Metrolist e invitado BitChord, las
    canciones se repetían en bucle (siempre las mismas 2, alternándose),
    aparecían notificaciones de «aprobación automática de sugerencia» que
    nadie envió (duplicadas) y micropausas/reanudaciones. Causa raíz: la
    app BitChord publica el FIN de una canción como frame `control`
    `setTrack`+`isPlaying:true` (protocolo Go: fin de canción =
    SetTrack(siguiente, isPlaying=true)); con anfitrión Metrolist,
    `suggest_to_metro_host` lo traducía a SUGERENCIA de la pista que
    ACABA de sonar, el toggle de aprobación automática la reencolaba al
    frente (`queue.insert(0)`) y el ciclo se retroalimentaba para
    siempre. Fix en dos piezas: (a) `BcRoomExt.played_ids` — memoria
    anti-eco con las últimas 16 pistas que fueron actuales en la sala
    (la reproducción en una sala sincronizada es global: sonó para
    todos), alimentada desde el núcleo en `playback_action` cuando se
    aplica CHANGE_TRACK/SKIP_NEXT/SKIP_PREV (cubre host BC, host
    Metrolist y auto-approve); (b) `suggest_to_metro_host` descarta como
    eco toda pista de esa memoria — un `setTrack` de una pista que ya
    sonó es estado, no intención de usuario; las pistas NUEVAS siguen
    llegando como sugerencias (colaboración cross-protocolo intacta,
    verificada). Regresión `tests/loop_regression.rs` (2 E2E): el eco
    de fin de canción no genera sugerencias ni re-sonar, y el setTrack
    genuino sigue sugiriendo. Suite: 243→245.
16. **Fuzzing del decodificador + suite de reproducción real (ronda 15)**
    — (a) `fuzz/fuzz_targets/wire_decode.rs`: campaign cargo-fuzz sobre
    `decode_request` + todos los decoders de payload (JoinRoom,
    PlaybackAction, Suggest, Kick, Transfer, Reconnect, SyncState,
    Envelope comprimido con gzip inválido): **6.020.710 ejecuciones en
    241 s, 0 crashes, 0 artifacts** — cualquier frame malformado da Err
    limpio. (b) `tests/playback_e2e.rs` (11 E2E): prevención de los
    fallos de campo «no arrancó / se me pegó / no reproduce» en los tres
    clientes × ambos roles — JOIN_APPROVED lleva el RoomState completo
    (pista+posición+is_playing) al aprobado (contrato anti «no arrancó»),
    posición avanza en el tiempo (dos muestras 1.2 s difieren ~1.2 s),
    invitado lento 3 s no bloquea al host ni pierde el PAUSE diferido,
    SEEK llega exacto, cross-protocolo Metro↔BC↔Mochy con misma pista y
    reanudación sin reinicio, long-poll REST BC de 15 s con aprobación
    del host Metro en vivo. Semántica verificada: auto-approve BC/Mochy
    requiere host conectado; con host Metro SIEMPRE hay banner (incluye
    invitados BC vía REST long-poll y Mochy vía hello). Suite: 232→243.
15. **Batería adversarial: seguridad, resistencia y funcionalidad (ronda 14)**
    — 21 pruebas E2E que intentan ROMPER invariantes en los tres
    protocolos como anfitrión e invitado. Hallazgos de auditoría: el
    servidor resiste los ataques diseñados — (a) acciones host-only
    (playback, approve, kick, transfer) rechazadas a invitados con
    not_host; (b) kick revoca TODOS los tokens del usuario (revoke_user)
    y su RECONNECT posterior cae con session_not_found; (c) join a
    sala inexistente rechazado en los tres protocolos (protobuf
    room_not_found, REST 404, l2g 404 textual pre-upgrade); (d) WS
    BitChord con token inventado rechazado pre-upgrade; (e)
    maxMembers=99 rechazado con 422 validation_error (rango 2–10, sin
    escalado por payload); (f) flood de 40 conexiones cortado por el
    limitador per-source (429, tope 32) y el servidor sigue vivo; (g)
    cola de 2500 pistas de un solo frame limitada (MAX_QUEUE_INPUT/
    BYTES); (h) rate de mensajería 60 msg/s con penalización; (i) churn
    de 30 guests consistente (USER_LEFT por cada uno); (j) posición
    compensada en PLAY (no reinicia); (k) sanitización de NUL/control y
    longitudes; (l) idempotencia de sugerencias duplicadas; (m) la
    sugerencia de pista ya en cola NO produce error de servidor (el
    «Track is already playing or queued» de los logs de campo lo emite
    la APP Metro contra su cola local — el núcleo resuelve con banner
    único o suggestion_approved inmediato). Suite: 211→232.
14. **Matriz E2E 3×3 y notificación inmediata universal (ronda 13)** —
    auditoría con pruebas end-to-end de las 9 combinaciones
    anfitrión→invitado (Metrolist/BitChord/Mochy) más el escenario de
    reinicio del servidor (post-mortem del redeploy de Render). Cuatro
    hallazgos con el mismo patrón: el broadcast protobuf del núcleo es
    invisible para los adaptadores JSON, y cada control solo notificaba
    en el acto a su propio protocolo — (a) un `queueAdd` de un invitado
    BitChord con anfitrión BitChord solo actualizaba al emisor (el host
    veía la cola en el heartbeat de 5 s): `broadcast_bc_state` ahora viaja
    con frame `queue` junto al `state`; (b) la sugerencia de un invitado
    Metrolist a un anfitrión Mochy se enviaba como trama binaria que su
    runner descarta: `suggest_track` ahora emite `broadcast_mochy_
    suggestions` al host Mochy; (c) un cambio de pista de anfitrión
    Metrolist/BitChord nunca llegaba en el acto a los invitados BitChord
    (heartbeat de 5 s) ni Mochy (ninguno): `playback_action` ahora llama
    `notify_bc_state_and_queue` y `broadcast_mochy_state` tras cada
    control, con el núcleo como punto único; (d) el gate del PLAY
    encadenado BitChord abortaba con CUALQUIER mensaje encolado (ronda 13:
    el notify nuevo encola `state` legítimos) — ahora solo aborta con un
    error real. La matrix capturó además el flujo del restart de campo:
    RECONNECT con token tras la caída restaura la sesión en gracia y el
    invitado sigue viendo la pista en curso (los «Room not found» de los
    logs fueron el barrido de la sala vacía tras 120 s de retención,
    inevitable cuando el redeploy tarda más que la gracia con la sala ya
    sin miembros conectados). Suite: 199→211.
13. **Sugerencias y membresía entre protocolos (ronda 12)** — tres fixes de
    campo reportados juntos: (a) `approve_suggestion` devolvía
    `duplicate_track` y dejaba la sugerencia viva → el banner del anfitrión
    reproponía lo ya aprobado para siempre (el usuario veía «acepta la
    sugerencia» con el auto-approve activo y la consola repetía el error):
    ahora la aprobación de una pista ya sonando/en cola es idempotente — se
    limpia el registro y se notifica al autor como aprobada; la
    re-sugerencia de una pista ya en cola también notifica en vez de
    devolver error de servidor (el INVITADO ve «ya está añadida»); (b) el
    broadcast de membresía del núcleo (`user_joined/left/reconnected/
    host_changed`) solo se traducía a BitChord: los sockets Mochy nunca
    recibían `members` cuando entraba/salía alguien de otro protocolo y la
    sala Mochy mostraba al anfitrión solitario — ahora `broadcast_with`
    también dispara `broadcast_mochy_members` y saltea el framing protobuf
    para sockets BitChord y Mochy (las tramas binarias encoladas ocupaban
    la cola de salida a sabiendas de que el runner las descartaría); (c)
    con anfitrión Mochy, un cambio de pista solo llegaba a BitChord por el
    heartbeat de 5 s — `mochy_host_control` ahora emite `state`+`queue`
    al BitChord en el acto tras cada control (la causa del «se me pega»:
    el invitado BitChord seguía en la pista vieja mientras el `setTrack`
    del anfitrión ya avanzaba). NOTA: el fix (b) es también la raíz del
    «anfitrión solo» de Mochy: su cliente decide la barrera de arranque
    con `listening > 1` — al no ver invitados, no pausaba ni esperaba
    `ready` y BitChord recibía CHANGE_TRACK+PLAY sin barrera.
12. **Cableado de Mochy** — la tarjeta permanece centrada abajo, botón a la
    derecha; su borde superior sigue en SVG `(200,290)` y su posición no se
    toca. El puerto flota en `(196,272)` con radio `3`, unido solo al cable de
    ida, en el lado izquierdo, separado de la tarjeta y apuntando a ella, como
    Metro/BitChord. Dos cables verticales separados suben hasta `y=172`: ida en
    `x=196` desde el puerto y regreso en `x=204`, cuyo extremo inferior queda
    libre junto al puerto. El punto rosa sale del puerto, sube por la ida, cruza
    oculto bajo la sala y baja por el regreso; al completar el ciclo reaparece
    en el puerto. Duración `3.737s` iguala la velocidad lineal de Metro (`2.5s`,
    139.14 unidades): 208/3.737 ≈ 55.66 unidades/s.

### Notas de campo que conviene recordar

- El avatar/handle de Mochy **solo viaja en salas locales** (`sayHello`
  lo condiciona a `current.local`): en remoto la app solo manda el
  nombre. No es un bug del servidor; es privacidad deliberada de su
  protocolo («other people's servers only ever get the name»).
- El otro servidor comunitario de Metrolist responde 200 en vez del 101
  de upgrade en su `/ws` — la app entra en bucle «reconectando»; no son
  los códigos numéricos.
- El chequeo de salud de Mochy (`TogetherServers.check`) exige
  `protocol == 1` y `mode == "rooms"`; `officialOnly:false` deja pasar
  forks. Su input de URL normaliza `https://` y `/l2g` automáticamente.
- Metrolist usa la URL **literal** sin añadir camino y exige `wss://`
  para hosts públicos: por eso existen los aliases de upgrade en `/` y
  `/ws/`.

## Despliegue (resumen operativo)

- Binario único estático musl; variables: `PORT`, `DATABASE_FILE`
  (disco persistente), `UA_POLICY_FILE`, `UA_ADMIN_TOKEN`,
  `TRUSTED_PROXY_CIDRS`.
- Docker: `docker build -t zynchro .` — Render (blueprint `render.yaml`,
  disco en `/data`), Railway (`railway.json`), VPS (`deploy/vps/
  zynchro.service`). CI valida el Dockerfile en cada push con un
  smoke de `/healthz` bajo `PORT` inyectado.
- Sin TLS propio: siempre detrás del proxy de la plataforma (que termina
  HTTPS y reenvía WS).
- Sitio: GitHub Actions despliega `index.html` + `i18n.js` a Pages con
  `scripts/build_localized_pages.py` (7 idiomas). El workflow lleva
  `enablement: true` porque el sitio se deshabilitó solo una vez (caída
  del run de ronda 6) y esa línea lo rehabilita automáticamente.

## Convenciones

- Comentarios en español (así es el código heredado); mensajes de commit
  «Ronda N: …». Los tests nuevos deben reproducir el bug antes del fix
  cuando sea posible (estilo de las suites de paridad).
- Cliente Metrolist de referencia: fuente de metroserver. BitChord: el
  repo Go de BitChord (`MayControl`, `Step(±1)`). Mochy: su app Kotlin
  (`Together.kt`, `TogetherPlayback.kt`, `LocalRoom.kt` — la referencia
  del protocolo l2g).
- Al añadir un protocolo o control: primero el invariante del núcleo,
  luego la traducción en el adaptador, luego el test de integración que
  cruce los dos lados.

[MetrolistGroup/metroserver]: https://github.com/MetrolistGroup/metroserver
