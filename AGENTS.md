# AGENTS.md — Zynchro

Guía técnica interna para agentes (humanos o IA) que trabajen en este
repositorio. Léela completa antes de tocar código. El README es el
documento público (inglés primero, español después); este archivo guarda
la memoria de *por qué* el código es como es: el mapa del proyecto, la
fusión de los tres protocolos, el inventario de pruebas y el registro de
correcciones con causa raíz. Si corriges algo nuevo, añádelo al registro.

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
tests/          9 suites de integración/paridad (ver inventario abajo)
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
3. **Solo el anfitrión cambia la pista con anfitrión Metrolist**: el
   `setTrack`/`next`/`previous`/`queueAdd` de un invitado se entrega al
   anfitrión como **sugerencia** (invariante upstream de Metrolist y del
   Go de BitChord). Con anfitrión BitChord/Mochy hay auto-aprobación
   integrada en `join_room`.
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
  `setHostOnlyControl`) mutan la extensión de sala.
- **Mochy**: `hello` con `hostKey` reclama el asiento de anfitrión (rejoin
  de su sesión), `memberId` revive un asiento caído dentro de la gracia,
  `spectate` entra sin asiento. Autoplay = **barrera de tres frames**:
  `load` a los invitados → cada uno responde `ready` → el servidor emite
  `start` con `atServerMs` y todos arrancan a la vez (sin `start`, solo
  suena el anfitrión local). El `state` l2g toma el `at` de la barrera
  para que el cálculo de posición del cliente sea exacto.
- **Mixer**: una sala puede tener anfitrión Mochy con invitados Metrolist
  y BitChord a la vez (y viceversa). El banner de aprobación de joins del
  anfitrión Metrolist funciona igual para invitados de cualquier app.

## Inventario de pruebas (199 en verde)

`cargo test --all` — CI ejecuta además `fmt --check` y `clippy -D warnings`.

| Suite | Tests | Cubre |
| --- | --- | --- |
| `store_tests` | 22 | persistencia redb, migraciones, formatos legacy |
| `parity_protocol` | 15 | paridad del códec wire (envelopes gzip, campos protobuf) |
| `parity_rooms_playback` | 30 | paridad de salas/reproducción, saltos `Step(±1)` |
| `parity_lifecycle_sync` | 29 | reconexiones, failover, limpieza, formatos de código |
| `server_smoke` | 30 | flujos Metrolist end-to-end, aliases de handshake `/`, `/ws/` |
| `bridge_integration` | 12 | REST BitChord, auth, sala compartida bidireccional, alias 6↔8, sugerencias cross-protocol |
| `mochy_integration` | 7 | l2g v1 completo: health/crear/hello/sugerencias/barrera/relay next/resume |
| `bitchord_native_controls` | 7 | controles nativos BitChord + bloqueo host-only |
| unitarias en crate | 45 | códigos, wire, modelos |
| `docker` (job CI) | — | construye la imagen y comprueba `/healthz` con `PORT` inyectado |

## Registro de correcciones (causa raíz → arreglo → test)

Orden cronológico de las 8 rondas de trabajo. Cada fix de campo se
verificó contra el código fuente de la app cliente correspondiente antes
de implementarse.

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
