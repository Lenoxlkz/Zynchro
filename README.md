# metrolist-bridge

Servidor híbrido y unificado en Rust que permite a los clientes móviles de
**Metrolist** y **BitChord** conectarse a una misma instancia, en un único
puerto, crear salas compartidas y escuchar música sincronizada entre ambas
plataformas — **sin modificar los clientes** (ambas apps permiten configurar
una URL de servidor personalizada).

Basado en el código fuente de [MetrolistGroup/metroserver] (fork), añadiendo
el protocolo REST + WebSocket/JSON de BitChord ([kushagrasinghx/BitChord])
junto al protocolo WebSocket/Protobuf+gzip original.

## Arquitectura

- **Un único listener TCP** (hyper 1.x + despachador manual de metroserver).
- **Núcleo agnóstico**: `Server` / `Room` / `RoomState` originales de
  metroserver como única fuente de verdad de cada sala.
- **Dos adaptadores** sobre ese núcleo:
  - **Metrolist**: `/ws`, binario Protobuf (`metroproto`) con gzip.
  - **BitChord**: `GET /healthz`, `GET /api/time`, `POST /api/parties`,
    `POST /api/parties/{code}/join`, `POST /api/parties/{code}/leave`,
    `GET /api/parties/{code}` (Bearer), `GET /api/parties/{code}/preview`
    y `GET /ws/parties/{code}` con `Authorization: Bearer <token>` (o
    subprotocolo `bitchord.token.<hex>` para navegadores; se refleja
    `bitchord.v1` solo si el cliente lo ofreció). Frames JSON `welcome`,
    `state`, `queue`, `members`, `activity`, `pong`, `error`, `bye`.
- **Traducción bidireccional**: cada mutación del núcleo se difunde en el
  formato nativo de cada socket: Protobuf+gzip a Metrolist, JSON a BitChord
  (y viceversa). Ver `docs/technical-proposal.md` §3 para la tabla de mapeo
  completa.
- **Códigos de sala unificados**: 6 caracteres del alfabeto
  `1234567890QWERTYUPASDFGHJKZXCVBNM` (sin `O`, `I`, `L`); la normalización
  BitChord (mayúsculas + `O/I/L→0/1`) se aplica en todos los puntos de
  entrada, de modo que una sala creada desde Metrolist se abre en BitChord y
  viceversa.
- **Sesiones/tokens unificados**: los tokens Bearer de BitChord son los
  tokens de sesión del núcleo; se persisten en `redb` con el resto del
  estado y valen para reconnect (Metrolist) y rejoin (BitChord).
- **Política de User-Agent**: sin cambios en el formato (`ua_policy.json`);
  los UAs de BitChord/okhttp pasan con la política por defecto (`allow`).

## Ejecutar

```bash
# requisitos: Rust 1.100, protoc (PROTOC=/ruta/a/protoc si no está en PATH)
cargo run --release            # PORT=8080 por defecto
PORT=9001 DATABASE_FILE=/tmp/db.redb UA_POLICY_FILE=ua_policy.json ./metrolist-bridge
```

Estático con musl:

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

## Configuración de los clientes

- **Metrolist** → URL del servidor: `http://<host>:<port>`
- **BitChord** → URL del servidor: `http://<host>:<port>` (mismo host y puerto;
  el backend espera `/healthz`, `/api/*` y `/ws/parties/*`).

## Tests

```bash
cargo test    # 171 tests: suite de paridad original + tests de integración híbrida
```

`tests/bridge_integration.rs` cubre: ciclo REST completo de BitChord
(health/time/create/join/leave/preview/errores), WS JSON con reloj
(ping/pong), y **sala compartida real**: host Metrolist (Protobuf sobre
`/ws`) + guest BitChord (REST+JSON) — join aprobado por el host,
`change_track`/`play` Protobuf vistos como `state` JSON, y
`seek`/`pause` JSON llegando como `sync_playback` Protobuf al host.

## Decisiones técnicas (resumen)

1. **hyper + despachador manual (no Axum)**: menor latencia y RAM, cero
   dependencias nuevas, compilación musl simple y paridad con el upstream de
   metroserver. El bucle WS de Metrolist (framewriter propio con
   `try_write`/`try_read_buf`, anti-inanición) se conserva intacto.
2. **`RwLock<Registry>` + `RwLock<RoomInner>` + `sync_gate` por sala (no
   DashMap)**: el registro indexa 8 colecciones coherentes; las guardas son de
   microsegundos sin `.await` dentro; el lock por sala evita contención
   global y el orden gate → registry → inner → cola de salida evita
   interbloqueos (documentado en `src/server.rs`).
3. **Ninguna guarda cruza un `.await`**: el patrón
   `let (payload, clients) = { ...guardas...; (payload, clients) };` seguido
   de broadcast fuera del bloque, heredado del upstream, se mantiene.

Detalle y justificación completa en `docs/technical-proposal.md`.

## Estructura del fork respecto a metroserver

| Archivo | Cambio |
| --- | --- |
| `src/codes.rs` | **nuevo** — alfabeto/longitud/normalización comunes de códigos |
| `src/bitchord.rs` | **nuevo** — modelos wire JSON (camelCase exacto de BitChord) |
| `src/bitchord_api.rs` | **nuevo** — endpoints REST, handshake y bucle WS JSON, traducción de controles y difusión `state` |
| `src/http.rs` | rutas nuevas (`/healthz`, `/api/*`, `/ws/parties/*`) + reflejo condicional de subprotocolo |
| `src/server.rs` | `generate_room_code()` delega en `codes::generate_code()` |
| `src/rooms.rs` | normalización de código al unirse con la regla BitChord |
| `src/client.rs` | flag `is_bitchord` + exclusión del broadcast Protobuf |
| `src/websocket.rs` | `parse_header`/`unmask`/`Header` a `pub(crate)` para reutilización |
| `tests/bridge_integration.rs` | **nuevo** — integración híbrida |

[MetrolistGroup/metroserver]: https://github.com/MetrolistGroup/metroserver
[kushagrasinghx/BitChord]: https://github.com/kushagrasinghx/BitChord
