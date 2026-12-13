# STORM — Diseño de `meta`: Raft propio y máquina de estados (Bloque 2)

Estado: **borrador para aprobar antes de escribir código**. Etiquetas: **[Hecho]** verificado en el repo o en el sandbox; **[Decisión]** elegido aquí, con razón; **[Suposición]** sin verificar, con el punto donde se mide; **[Estimación]** cálculo a contrastar con medidas. Un número marcado `⟂` es provisional y se confirma en el entregable 7.

**Fuente del algoritmo.** Raft según Ongaro y Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014). **[Suposición]** Cito sus reglas de memoria: el paquete del proyecto no incluye el artículo, así que cada regla marcada «(paper)» se debe cotejar con él antes de la defensa. Las conferencias adjuntas (m06, m08, m09) son páginas-resumen de capítulo; de ellas solo uso lo que listan (ver §14). No les atribuyo el algoritmo.

---

## 1. Alcance y supuestos confirmados

| | Supuesto | Concreción en este diseño |
|---|---|---|
| (a) | Lecturas linealizables con ReadIndex | §8. Con dos precisiones: el líder debe haber confirmado ya una entrada de **su** mandato, y la ronda de latidos que lo confirma debe enviarse **después** de recibir la lectura |
| (b) | `fsync` antes de confirmar cada lote | §4. «Confirmar» = responder a `AppendEntries` o `RequestVote`, y contar la propia copia del líder para el commit. Un lote = todo lo que un evento cambia (truncado + entradas + estado duro) con un solo `fsync` |
| (c) | CP en partición | §10. La mayoría sigue; el líder en minoría se retira (CheckQuorum) y rechaza con `no_quorum` o `not_leader` |
| (d) | Un bucle por réplica movido por mensajes y temporizadores | §3. Implementado como **serialización por un único cerrojo**, sin goroutines en el núcleo. Con `clock.Manual` + `simnet` todo corre síncrono en el hilo del test |

**Fuera de alcance:** cambios de membresía, transferencia de liderazgo, Pre-Vote (ver §13), lecturas de seguidor, compresión del log. Membresía estática de 5 réplicas, quórum 3.

**Modelo de fallos** **[Decisión]**: parada con recuperación (crash-recovery), mensajes perdidos, duplicados y reordenados, particiones simétricas y asimétricas, discos que pierden el sufijo **no sincronizado** al caer. No hay fallos bizantinos ni corrupción silenciosa en medio del WAL (esa se detecta y se aborta, §5). **Los relojes solo gobiernan temporizadores locales; ninguna garantía de safety depende de ellos.** Las marcas de tiempo guardadas en el estado son datos informativos.

---

## 2. Estructura de paquetes

```
internal/raft      núcleo (Node), tipos de mensaje, interfaces Storage/Transport/StateMachine,
                   MemStorage (tests, con pérdida del sufijo no sincronizado), FileStorage (WAL)
internal/raft/raftsim   Transport sobre simnet (serializa cada mensaje a JSON) + comprobador de invariantes
internal/raft/nethttp   Transport sobre net/http (rol node), una goroutine de E/S por par
internal/meta      comandos, máquina de estados determinista, handlers HTTP de PROTOCOLO §4
cmd/meta           arranque: config -> FileStorage -> Node -> rutas
```

**[Decisión]** `internal/config` no se toca: los parámetros de Raft se leen en `internal/meta` con el mismo `getenv` (§6).

---

## 3. Núcleo dirigido por eventos

```go
type Storage interface {
    Load() (HardState, []Entry, error)                  // al arrancar
    Save(hs *HardState, truncateFrom uint64, es []Entry) error // durable al volver (fsync)
    Close() error
}
type Transport interface{ Send(to string, m Message) }  // no bloquea; best effort
type StateMachine interface{ Apply(index uint64, data []byte) any } // determinista

func New(cfg Config, st Storage, tr Transport, sm StateMachine, clk clock.Clock, log *slog.Logger) (*Node, error)
func (n *Node) Start()
func (n *Node) Step(from string, m Message)              // entrada de mensajes
func (n *Node) Propose(data []byte, cb func(result any, err error))
func (n *Node) Read(fn func(), cb func(err error))       // ReadIndex; fn se ejecuta dentro del cerrojo
func (n *Node) Status() Status
func (n *Node) Stop()
```

**Eventos** (únicas entradas): `Step`, vencimiento del temporizador de elección, del de latido y del de CheckQuorum, `Propose`, `Read`, `Stop`. Cada uno toma `n.mu`, muta el estado, llama a `Storage.Save` si cambió algo persistente, **y solo después** llama a `Transport.Send`.

- **[Decisión] Sin goroutines en el núcleo.** Los callbacks (`cb`) se invocan dentro del cerrojo; el llamador que quiera esperar (el handler HTTP) convierte el callback en un canal.
- **[Decisión] Temporizadores con generación.** `Stop()` de un temporizador puede devolver `false` si el callback ya está en cola (`clock.Real`). Cada temporizador lleva un contador de generación; un callback con generación vieja no hace nada.
- **[Decisión] Mensajes inmutables.** `simnet` entrega el **mismo** objeto en las copias duplicadas, y el emisor puede reutilizar sus slices. `Send` copia las entradas y el receptor nunca modifica un mensaje.
- **[Decisión] Aleatoriedad inyectada.** `Config.Rand` (semilla por réplica en tests; `crypto/rand` en producción). Sin `math/rand` global.
- **[Decisión] Fallo de disco = parada.** Si `Storage.Save` falla, el nodo se marca `halted`, no responde ni envía más y el proceso termina. Seguir tras un `fsync` fallido violaría «persistir antes de responder».
- **Límite honesto.** El cerrojo garantiza atomicidad de cada evento, **no** un orden determinista en producción (ahí lo decide el planificador). La reproducibilidad es propiedad del arnés (`Manual` + `simnet`), no del binario.
- **Qué NO cubre `simnet`** **[Hecho]**: no serializa. Por eso `raftsim` pasa cada mensaje por `json.Marshal`/`Unmarshal` al enviar, y el transporte HTTP tiene su propio test con `httptest` (reloj real, no determinista).

**Mensajes** (JSON; ruta interna única `POST /raft/v1/message`, rol `node`, cabecera `X-Storm-Node` con el emisor; el receptor responde `204`). **[Hecho, `internal/raft/raftnet`]** El transporte HTTP es **simétrico y de un solo sentido**: las respuestas de Raft (`vote_resp`, `append_resp`) son mensajes aparte que el receptor envía por el mismo mecanismo, igual que en `simnet`, de modo que el núcleo no distingue una red de la otra. Una goroutine de E/S por par con una cola de 64: si se llena, **se descarta el mensaje más viejo** (un latido atrasado no sirve) y Raft lo trata como cualquier pérdida. Límite honesto: el token de rol `node` es compartido, así que autentica «un nodo», no «este nodo»; `X-Storm-Node` lo declara el emisor.

| Mensaje | Campos |
|---|---|
| `RequestVote` | `Term, CandidateID, LastLogIndex, LastLogTerm` |
| `RequestVoteResp` | `Term, VoteGranted` |
| `AppendEntries` | `Term, LeaderID, PrevLogIndex, PrevLogTerm, Entries, LeaderCommit, Seq` |
| `AppendEntriesResp` | `Term, Success, MatchIndex, ConflictIndex, ConflictTerm, Seq` |

`Seq` (extensión, no está en el artículo) identifica la ronda de latidos para ReadIndex (§8). `MatchIndex` en la respuesta (= `PrevLogIndex + len(Entries)` si éxito) hace que el líder actualice `matchIndex` sin recordar qué envió: robusto ante duplicados y reordenación. `ConflictIndex/ConflictTerm` aceleran el retroceso de `nextIndex` (optimización descrita en el artículo; se prueba en el test de logs divergentes).

---

## 4. Qué se persiste y por qué `fsync` antes de responder

| Estado | ¿Persistente? | Razón (qué rompería si se perdiera) |
|---|---|---|
| `currentTerm` | Sí | Una réplica que reinicia con un mandato menor podría votar de nuevo en un mandato ya votado ⇒ **dos líderes en un mandato** (Election Safety) |
| `votedFor` | Sí | Igual: votar a dos candidatos en el mismo mandato |
| `log[]` | Sí | Una entrada confirmada a un líder o aceptada por un seguidor cuenta para el quórum. Si desaparece al reiniciar, un commit pudo perderse (Leader Completeness / State Machine Safety) |
| `commitIndex`, `lastApplied`, `nextIndex`, `matchIndex` | No | Se reconstruyen: el líder los recalcula; el estado se reconstruye reaplicando el log |
| Estado de la máquina de estados | No (sin snapshots) | Es función determinista del log; al arrancar, se reaplica desde el índice 1 conforme avanza `commitIndex` |

**Regla de orden [Decisión]:** (1) mutar memoria, (2) `Storage.Save` (con `fsync`), (3) enviar respuestas/mensajes que dependan de ese estado. En concreto:

| Acción | Se persiste antes de… |
|---|---|
| Pasar a candidato (`term++`, `votedFor=yo`) | enviar `RequestVote` |
| Conceder un voto | enviar `RequestVoteResp{granted}` |
| Aceptar entradas de un líder | enviar `AppendEntriesResp{Success}` |
| El líder agrega entradas propias | contar su propia copia en el quórum de commit y enviarlas |

**[Decisión]** El líder **primero persiste, luego envía** (no en paralelo). Es más simple de razonar y probar; el coste es sumar un `fsync` a la latencia de commit. Se mide en el entregable 7 antes de optimizar.

**Agrupación [Decisión]:** el lote es lo que un evento cambia, con **un** `fsync`. Un `Propose` = un `fsync`. **No** se agrupan propuestas de peticiones HTTP distintas en este bloque: el volumen es de decenas de jobs, y la agrupación añade temporizadores que probar. Se reabre solo si la medida lo exige. **[Suposición]** un `fsync` en un volumen Docker cuesta del orden de 1–10 ms; se mide al principio del entregable 3, con un microbenchmark sobre `FileStorage`, antes de afirmarlo.

**Cabecera del WAL [Decisión]:** el primer registro guarda `node_id` y el conjunto ordenado de pares (`n1..n5`). Si el proceso arranca con otra identidad u otro conjunto, **se niega a arrancar**. Evita un clúster partido por una `STORM_META_PEERS` mal copiada. Test: `TestWALRefusesDifferentPeerSet`.

---

## 5. Formato del WAL y recuperación

Un solo fichero `meta.wal` en `STORM_DATA_DIR/meta/`, solo se añade al final. Registro (**formato v1, enmendado en el entregable 3**: dos CRC en vez de uno, ver abajo):

```
+---------+----------+----------+------+-----------+
| len u32 | hcrc u32 | pcrc u32 | type | payload   |      little endian
+---------+----------+----------+------+-----------+
len  = 1 + len(payload)           (type + payload; len >= 1)
hcrc = CRC-32C(len, 4 bytes)      protege el campo len
pcrc = CRC-32C(type || payload)   (hash/crc32, Castagnoli)
```

| type | Registro | Payload |
|---|---|---|
| 1 | Cabecera | magia `STORMWAL`, versión, `node_id`, pares ordenados |
| 2 | Estado duro | `term u64`, `votedFor` (cadena, vacía = nadie) |
| 3 | Entrada | `index u64`, `term u64`, `kind u8` (0 no-op, 1 comando), `data` |
| 4 | Truncado | `fromIndex u64`: descarta las entradas con índice ≥ `fromIndex` |

**Escritura [Hecho, `internal/raft/wal.go`].** Un `Save` serializa **todos** sus registros en un único buffer, hace un `write` y un `fsync`. Orden dentro del lote: truncado, entradas, estado duro. Un `Save` sin cambios no hace `fsync`. Los argumentos inválidos (hueco de índices, truncado fuera de rango, mandato que baja) se rechazan **sin tocar el fichero**; un fallo de E/S deja el almacenamiento inutilizable y el nodo se detiene (§3). El truncado es un registro más (solo se añade al final), lo que evita `ftruncate` de la parte confirmada. Coste: el fichero crece con basura sin snapshots. Al crear el fichero se hace `fsync` del fichero **y** del directorio padre. Un fichero sin cabecera durable (caída durante la creación) se reinicia: la cabecera precede a cualquier `Save`, así que no se había confirmado nada.

**Reapertura (`OpenFileStorage`).** Se leen los registros en orden y se reconstruye el log (aplicando truncados). Reglas, en este orden:

1. Registro completo, con `hcrc` y `pcrc` válidos y coherente con lo anterior (índice = último+1, mandatos que no bajan, cabecera primero y única) ⇒ se aplica.
2. **Cola rota ⇒ se descarta** (`ftruncate` + `fsync`, se registra `wal_tail_truncated` con los bytes descartados). Solo en estos cuatro casos, todos al final del fichero: (a) quedan menos de 12 bytes (cabecera cortada); (b) `hcrc` válido y el payload llega más allá del EOF; (c) `pcrc` inválido **y** el registro termina exactamente en el EOF; (d) `hcrc` inválido pero desde ahí hasta el EOF todo son ceros (relleno al extender el fichero).
3. **Todo lo demás ⇒ `wal_corrupt` y el proceso no arranca:** `hcrc` inválido sin ser ceros, `len` implausible (0 o > 8 MiB), `pcrc` inválido con más bytes detrás, hueco o repetición de índices, mandato que baja, tipo desconocido, cabecera repetida o ausente. Un WAL de otro `node_id` u otro conjunto de pares ⇒ `wal_peer_set_mismatch`.

**Por qué esa frontera [Decisión].** Con `fsync` antes de responder, lo que puede estar a medio escribir al caer es solo lo **no confirmado**, siempre al final; descartarlo es seguro (nadie contó con ello). Descartar un registro del medio tiraría entradas que pudieron estar en un quórum. Falla en vez de mentir.

**Enmienda: por qué dos CRC.** El diseño inicial tenía un solo CRC sobre `type || payload`. Al escribir la regla de recuperación se vio el defecto: un bit volteado en el campo `len` de un registro **intermedio** que lo haga sobrepasar el EOF es indistinguible de una cola cortada, y se descartarían en silencio todas las entradas posteriores, quizá confirmadas. `hcrc` protege `len` aparte: si no cuadra y no son ceros, se rechaza. Verificado exhaustivamente: `TestWALBitFlipBeforeLastRecordRefusesToStart` voltea un bit en **cada** byte anterior al último registro y exige rechazo.

**Límites honestos del WAL.**
- **Conservador en el último registro:** un `len`/`hcrc` dañado, o basura no nula con forma de cabecera al final, se **rechaza** aunque pudiera ser una cola rota. Es mejor no arrancar que adivinar. *Consecuencia:* una réplica con `wal_corrupt` queda fuera hasta que se reconstruya, y sin cambios de membresía (fuera de alcance) cuenta como un fallo **permanente** de uno de los cinco nodos durante el experimento; el presupuesto de dos fallos simultáneos se reduce a uno.
- **`fsync` no es verificable en un test de proceso:** quitar el `fsync` no rompe ningún test, porque la caché de página sobrevive a la caída del proceso. Solo se protege por revisión, por el contador `Syncs()` y por la medida de latencia (`TestWALFsyncLatencyReport`: si la mediana de `Save` es de decenas de µs, el disco **no** sincroniza). Una prueba real exige cortar la energía; no se hace.
- Sin bloqueo de fichero: dos procesos sobre el mismo directorio corromperían el WAL. `nodeinit` mata el grupo de procesos antes de reiniciar; no se verifica aquí.

**Tests de recuperación [Hecho]:** `TestWALRoundTripAndTruncate`, `TestWALTornTailEveryCut` (corte en **cada** desplazamiento del fichero; luego se vuelve a escribir y reabrir), `TestWALBitFlipBeforeLastRecordRefusesToStart`, `TestWALLastRecordDamage`, `TestWALZeroAndGarbageTail`, `TestWALRefusesDifferentPeerSetOrNode`, `TestWALReplayRejectsStructuralDamage`, `TestWALSaveRejectsBadArgumentsWithoutTouchingTheFile`, `TestNodeVoteSurvivesRestartOnFileWAL` y, sobre ficheros reales en el clúster simulado, `TestRestartRecoversWithFileWAL` y `TestChaosWithFileWAL`.

---

## 6. Temporizadores y su justificación

| Parámetro | Valor | Variable de entorno |
|---|---|---|
| Intervalo de latido `H` | **100 ms** ⟂ | `STORM_META_HEARTBEAT_MS` |
| Timeout de elección | uniforme en **[500, 1000) ms** ⟂ | `STORM_META_ELECTION_MIN_MS`, `_MAX_MS` |
| Periodo de CheckQuorum | `ElectionMin` (500 ms) | (derivado) |
| Timeout de una petición Raft HTTP | 300 ms ⟂ | `STORM_META_RPC_TIMEOUT_MS` |
| Espera de una escritura (`Propose`) | 2 s ⟂ | `STORM_META_PROPOSE_TIMEOUT_MS` |
| Espera de una lectura (`Read`) | 2 s ⟂ | `STORM_META_READ_TIMEOUT_MS` |
| Entradas por `AppendEntries` | ≤ 64 y ≤ 256 KiB | — |
| Tamaño máximo de un comando | 64 KiB | — |

**Criterio (artículo):** tiempo de difusión ≪ timeout de elección ≪ tiempo medio entre fallos. Cómo se concreta aquí:

1. **Tiempo de difusión [`fsync` medido; el resto, suposición].** **Medido en el disco del host (12 dic): `Save` de 1 entrada de 200 B + estado duro = mediana 6,0 ms, p95 6,3 ms, máx 9,9 ms (n=500)** (`TestWALFsyncLatencyReport`), dentro del rango supuesto de 1–10 ms; falta medirlo en el volumen Docker. Misma máquina, red bridge de Docker: RTT ≈ 0,2–1 ms y ~1–3 ms de HTTP+JSON (suposiciones) ⇒ una réplica tarda ~8–10 ms en confirmar un `AppendEntries`, y un commit (fsync del líder + el del seguidor más rápido de la mayoría) ≈ **12–15 ms** ⇒ ~70–80 escrituras/s en serie. Mantiene la decisión O3 (sin agrupar: umbral 10 ms). `H = 100 ms` es ~10× eso: el latido no domina la red (4 pares × 10 msg/s = 40 msg/s por líder).
2. **Mínimo de 500 ms = 5 latidos [Decisión].** Tolera perder o retrasar 4 latidos seguidos antes de sospechar. Hay una razón concreta además de la pérdida: cada nodo tiene `cpus: 2` y comparte CPU con el entrenamiento Python (`mlp`). **[Suposición]** Con una cuota CFS de Docker, un contenedor que agota su cuota queda congelado hasta el final del periodo (100 ms por defecto), es decir, todos sus procesos, también `meta`. Con 500 ms hacen falta ≥ 5 periodos de congelación seguidos para provocar una elección falsa. Esto se contrasta en el entregable 7 con un `mlp` real en el mismo nodo.
3. **Anchura del rango 500 ms [Estimación].** Dos seguidores sacan sus temporizadores con diferencia < `δ ≈ 15 ms` (≈ tiempo de que llegue un `RequestVote` y se persista el voto) con probabilidad `1 − (1 − δ/W)^n`. Con `n = 4` seguidores vivos tras caer el líder y `W = 500 ms`: **≈ 11 %**. Solo una parte de esos choques termina en voto dividido (≤ la mitad), así que ≈ 5 % de elecciones con una segunda ronda, coste esperado extra ≈ 0,05 × 750 ms ≈ **40 ms**.
4. **Latencia de conmutación esperada [Estimación]:** el primer seguidor en vencer es el mínimo de 4 uniformes en [500,1000): media `500 + 500/5 = 600 ms`; menos el tiempo transcurrido desde el último latido (≈ 50 ms de media) ⇒ ≈ 550 ms; más ronda de voto (~15 ms) y confirmación del no-op (~15 ms) ⇒ **≈ 0,6 s hasta poder escribir**. Predicción para el entregable 7: **mediana 0,55–0,7 s; p95 < 1,1 s; máximo con una ronda dividida < 2,2 s**.
5. **RPC 300 ms < `ElectionMin`:** una respuesta que llega después de que otro nodo ya pudo haber ganado no aporta; libera al emisor para el siguiente latido.
6. **Esperas de 2 s [Decisión]:** un líder aislado detecta su situación en ≤ 2 × `ElectionMin` = 1 s (§9); 2 s cubre eso con margen. Más espera solo alarga la respuesta del cliente.

**Qué falsaría esta tabla:** más de ~1 elección espontánea por minuto en un clúster sano con carga de entrenamiento (⇒ subir `ElectionMin`); mediana de conmutación > 1,5 s (⇒ bajarlo); `fsync` > 30 ms mediano (⇒ rehacer el punto 1).

---

## 7. Elección, replicación y commit

**Elección.** Seguidor sin contacto válido durante su timeout (aleatorio, se sortea de nuevo cada vez) ⇒ candidato: `term++`, `votedFor=yo`, `Save`, envía `RequestVote`, rearma el temporizador. **Voto concedido** si `m.Term == currentTerm`, `votedFor ∈ {"", candidato}` y el log del candidato está **al menos tan actualizado** (mayor `LastLogTerm`; a igualdad, mayor o igual `LastLogIndex`). Con 3 votos (incluido el propio) pasa a líder. Un candidato que recibe `AppendEntries` de un mandato ≥ el suyo vuelve a seguidor.

**Regla de mandato (todo mensaje) (paper):** `m.Term > currentTerm` ⇒ `currentTerm = m.Term`, `votedFor = ""`, seguidor, `Save` **antes** de procesar. `m.Term < currentTerm` ⇒ se rechaza respondiendo con el mandato actual (y se ignoran las *respuestas* de mandatos viejos).

**Al ganar.** `nextIndex[p] = último+1`, `matchIndex[p] = 0`, se añade una entrada **no-op** del nuevo mandato (§8) y se envía `AppendEntries` de inmediato. Después, uno por temporizador de latido.

**`AppendEntries` en el seguidor (paper), con las reglas finas:**

1. Mandato menor ⇒ rechazo. Mandato válido ⇒ reinicia temporizador, anota `leaderID`.
2. Si en `PrevLogIndex` no hay entrada de `PrevLogTerm` ⇒ `Success=false` con `ConflictIndex/ConflictTerm`.
3. **Solo se trunca ante conflicto real** (misma posición, mandato distinto). Un `AppendEntries` duplicado o viejo cuyas entradas ya coinciden **no** borra nada. Este es el fallo clásico; tiene su test (`TestDuplicateAppendDoesNotTruncate`).
4. Se anexan las entradas nuevas, `Save` (truncado + entradas, un `fsync`), y **solo entonces** se responde.
5. `commitIndex = max(commitIndex, min(LeaderCommit, índice de la última entrada nueva de ESTE mensaje))`. Usar `len(log)` en vez de la última entrada nueva puede confirmar entradas que el líder aún no ha validado; se prueba.

**Commit en el líder.** `matchIndex[líder]` es el último índice **persistido**. `N` se confirma si una mayoría (≥ 3) tiene `matchIndex ≥ N` **y** `log[N].term == currentTerm` (nunca se confirman entradas de mandatos anteriores por conteo; (paper, figura 8)). Las anteriores se confirman de rebote cuando lo hace una del mandato actual; por eso el no-op.

**Aplicación.** Para `lastApplied < commitIndex`: `sm.Apply(i, data)` en orden; si el líder tiene un `Propose` pendiente en ese índice **con el mismo mandato** invoca su `cb(result, nil)`.

**Reintento de retroceso.** Respuesta `Success=false` ⇒ `nextIndex[p]` sube/baja según `Conflict*` (mínimo 1) y se reenvía sin esperar al latido.

---

## 8. No-op, lecturas linealizables y CheckQuorum

**No-op del líder [Decisión, paper §8].** Al empezar un mandato el líder añade una entrada vacía de ese mandato. Sirve para: (1) poder confirmar las entradas de mandatos anteriores (§7) y (2) saber su `commitIndex` real: **hasta que esa entrada no se confirme, el líder no sirve lecturas** (`Read` responde `not_ready`, mapeado a 503 `no_quorum`, reintentable).

**ReadIndex (supuesto (a)).** `Read(fn, cb)` en el líder:

1. Si no hay entrada confirmada del mandato actual ⇒ error (arriba).
2. `readIndex = commitIndex`; la lectura anota el `Seq` actual de latidos **más uno**, y fuerza una ronda inmediata con ese `Seq`.
3. Se espera a que una mayoría (incluido el líder) responda con `Seq ≥ el anotado` y `Term == currentTerm`. **Una respuesta a un latido anterior a la llegada de la lectura no vale**: podría haberse enviado antes de que otro líder ganara.
4. Se espera a `lastApplied ≥ readIndex`.
5. Se ejecuta `fn()` **dentro del cerrojo** sobre la máquina de estados y se llama a `cb(nil)`.
6. Si el líder pierde el mandato antes ⇒ `cb(ErrNotLeader)`; si se agota `ReadTimeout` ⇒ `cb(ErrTimeout)`.

**Garantía y su invariante.** Una lectura devuelve un estado que incluye todo lo confirmado antes de que la lectura empezara. *Dónde:* `Node.Read`. *Invariante:* una mayoría reconoció al líder en el mandato actual **después** del inicio de la lectura ⇒ ningún otro líder de mandato mayor pudo haber confirmado nada antes (dos mayorías se intersecan: 3+3 > 5). *Cómo se falsaría:* test donde el líder aislado responde `Read` tras empezar la partición, y donde se envía un latido viejo en respuesta tardía (`TestReadIndexRejectsStaleHeartbeatAck`).

**Coste [Estimación]:** una ronda de latidos (sin `fsync`): unos pocos ms.

**CheckQuorum [Decisión].** Cada `ElectionMin`, el líder cuenta cuántos pares respondieron algo válido desde la comprobación anterior; si él + respondedores < 3, **abdica** (seguidor, mismo mandato, líder desconocido) y falla sus `Propose`/`Read` pendientes. Detección en el peor caso ≤ 2 × `ElectionMin` = 1 s tras perder la mayoría. *Por qué:* sin esto un líder aislado se cree líder hasta el próximo contacto y devuelve pistas de líder erróneas a los clientes. *No es* un requisito de safety (la minoría nunca confirma nada de todos modos).

---

## 9. Máquina de estados `meta` (`internal/meta`)

**Determinismo [Decisión].** `Apply` solo usa el comando y el estado. Nada de reloj, azar, orden de mapas ni identificadores nuevos:

- **Marcas de tiempo (`at`)**: las pone el líder al proponer (con su reloj) y viajan **dentro** del comando. Son informativas y, con relojes de nodos distintos, pueden no ser monótonas entre cambios de líder. Con `started`/`commit`/`fail` el `at` lo pone el worker (PROTOCOLO §5).
- **`model_id`**: función determinista de `job_id` (UUID derivado de SHA-1 de `"storm-model:"+job_id`, `crypto/sha1` de la stdlib). Hay un modelo por job; así el commit es reproducible en cualquier réplica y reintentable.
- **Orden de listados**: por índice de creación en el log, no por `created_at`.

**Estado.** `datasets`, `jobs`, `models` (mapas por id) y `activeByName map[nombre]model_id`. **El «un solo activo por nombre» se cumple por construcción** (un mapa tiene un valor por clave); `is_active` se calcula al servir. Es más fuerte que el índice parcial de SQLite.

**Comandos** (JSON en `Entry.Data`; campo `type`):

| Comando | Efecto y reglas (portadas de `FakeCluster` salvo lo marcado ★) |
|---|---|
| `create_dataset` | Id nuevo y nombre libre ⇒ crea. ★ Mismo `id` **y** mismo cuerpo ⇒ devuelve el existente (200). Mismo nombre con otro id ⇒ `dataset_already_exists` |
| `create_job` | Dataset inexistente ⇒ `dataset_not_found`. Id nuevo ⇒ `PENDING`, `attempt=0`. ★ Mismo `id` y mismo cuerpo (`dataset_id, algorithm, params`; sin `at`) ⇒ el job existente; cuerpo distinto ⇒ `job_id_conflict` (cierra D2) |
| `assign{job_id, worker, from_attempt}` | **No estaba en la lista del entregable 5, pero los tests de fencing de `FakeCluster` lo necesitan.** `PENDING` o `RUNNING` ⇒ `attempt+1` y `worker`; el estado no cambia. ★ **`from_attempt` lo hace compare-and-set e idempotente**: sin él, un reintento tras un resultado desconocido (§11) saltaría de `attempt` 1 a 3. Mismo `worker` y `attempt = from_attempt+1` ⇒ el job existente (`Existing`); `attempt ≠ from_attempt` ⇒ `stale_attempt`. Job terminal ⇒ `invalid_transition` (como `InvalidJobTransition` de Python; no `job_already_terminal`). Sin ruta HTTP: lo usará el planificador (Bloque 3) |
| `started{job_id, attempt, at}` | ★ `attempt < 1` ⇒ `stale_attempt` (`FakeCluster` acepta `attempt=0` en un job nunca asignado). `attempt ≠ actual` ⇒ `stale_attempt`. Ya `RUNNING` ⇒ no-op (conserva el primer `started_at`). `PENDING` ⇒ `RUNNING`. Terminal ⇒ `job_already_terminal` |
| `commit{job_id, attempt, artifact, metrics, at}` | Orden de comprobación: job existe ⇒ `attempt` ⇒ estado. `SUCCEEDED` con la misma clave **y checksum** ⇒ idempotente (★ `FakeCluster` solo compara la clave). `SUCCEEDED` distinto o `FAILED` ⇒ `job_already_terminal`. `PENDING` ⇒ `invalid_transition` (★ código interno nuevo, ver §12). `RUNNING` ⇒ **en una sola aplicación**: job `SUCCEEDED` + modelo (versión `max+1` del nombre `dataset.name-algoritmo`, nuevo activo) + artefacto registrado |
| `fail{job_id, attempt, error_code, error, at}` | `attempt` ⇒ estado. `RUNNING`/`PENDING` ⇒ `FAILED`. ★ `FAILED` con el mismo `attempt` y `error_code` ⇒ idempotente (un worker que reintenta tras perder la respuesta, F8). Otro caso terminal ⇒ `job_already_terminal` |
| `set_active{model_id}` | Inexistente ⇒ `model_not_found`. Si no, `activeByName[nombre] = model_id` (rollback incluido) |

Un comando **rechazado se confirma igual**: ocupa una entrada del log, no cambia el estado, y su error es el mismo en todas las réplicas.

**Divergencias a resolver con Python (en el mismo commit que los tests Go).** `FakeCluster` y `tests/unit/test_fake_cluster.py` deben alinearse con las filas ★ para que sigan siendo la especificación. Son pequeños: `started`/`commit`/`fail` con `attempt<1`, `fail` idempotente, `create_dataset` y `create_job` idempotentes, `assign` con `from_attempt`. El checksum del commit idempotente **no** se porta a Python (el dominio Python no lo modela hasta el Bloque 5). `scripts/align_fake_cluster.py` aplica los cambios.

**Dedup de clientes [Decisión].** No hay tabla de sesiones de cliente: cada comando tiene clave natural (`dataset.id`, `job.id`, `(job_id, attempt)`, `model_id`) y es idempotente o se rechaza determinísticamente (tabla arriba). **Límite honesto:** `set_active` es idempotente en estado pero no «exactamente una vez»: si el cliente reintenta `activate(A)` tras perder la respuesta, y entre medias alguien activó B, el reintento vuelve a activar A. Es una historia linealizable válida (A, B, A), pero no es la que el cliente creía haber enviado. Se declara.

---

## 10. Particiones y qué responde cada nodo (supuesto (c))

| Nodo | Situación | Escritura | Lectura |
|---|---|---|---|
| Líder con mayoría | normal | 2xx/4xx de la máquina | ReadIndex |
| Líder aislado (minoría), antes de abdicar (≤ 1 s) | cree que lidera | acepta el `Propose`, **no confirma**; a los 2 s o al abdicar ⇒ 503 `no_quorum` (resultado **desconocido**, §11) | no logra ronda ⇒ 503 `no_quorum` |
| Líder abdicado / seguidor / candidato con líder conocido | — | 503 `not_leader` con pista | 503 `not_leader` |
| Seguidor/candidato sin líder conocido (pasó un timeout sin contacto) | — | 503 `not_leader`, `leader: null` | ídem |

**[Decisión]** Un seguidor **borra** su pista de líder cuando vence su timeout sin contacto: una pista vieja mandaría al cliente al lado aislado.

**Tras `Heal`.** La minoría vuelve a seguidor al ver un mandato ≥, trunca sus entradas no confirmadas por conflicto (§7, regla 3) y converge al log de la mayoría. Las entradas que había aceptado como líder aislado se pierden **sin haberse confirmado nunca**; sus `cb` recibieron `ErrLeadershipLost`.

**Efecto lateral conocido [Decisión de no mitigarlo en este bloque].** Sin Pre-Vote, un seguidor aislado sube su mandato cada timeout; al volver, su mandato mayor **fuerza al líder estable a abdicar**: una elección extra tras F5/F7. Es disponibilidad, no safety. Predicción para el entregable 7: tras `f7_heal` tras ≥ 5 s de aislamiento, el `term` sube al menos una vez más y hay una ventana ≤ ~1,2 s de 503 `not_leader`. Pre-Vote lo evitaría (§13).

**Dos fallos simultáneos (5 réplicas, 2 caídas cualesquiera).** Quedan 3 = quórum. *Por qué no se pierde lo confirmado:* todo commit está en ≥ 3 réplicas; cualquier conjunto de 3 supervivientes interseca con él (3+3 > 5) en ≥ 1 réplica que lo tiene. Para ganar una elección el candidato necesita **los 3 votos** (todos los vivos), y esa réplica solo vota por un candidato con log al menos tan actualizado ⇒ el ganador contiene todo lo confirmado (Leader Completeness). *Coste de liveness:* con exactamente 3 vivos, cualquier pérdida de un mensaje hacia uno de ellos retrasa la elección una ronda. Tres caídas: sin quórum, se rechazan escrituras y lecturas; **no se promete más**.

---

## 11. Qué sabe el cliente cuando algo falla (corrige un supuesto del Bloque 1)

**Hallazgo al diseñar [Hecho].** `ClusterUnavailable` en Python afirma «una operación que lanza esto NO tuvo efecto: el cliente puede reintentarla», y la ficha del Bloque 1 (I7) y la decisión nº 2 dicen que, si el clúster no acepta un job, no se crea ninguno. **Con Raft eso solo es cierto para parte de los casos:**

| Respuesta | Qué se sabe |
|---|---|
| 503 `not_leader` | La operación **no se propuso**. Sin efecto. Reintentar es trivial |
| 503 `no_quorum` por `Read` | Lectura: sin efecto |
| 503 `no_quorum` por `Propose` agotada o `ErrLeadershipLost` | **Resultado desconocido.** La entrada pudo haberse replicado a una mayoría y confirmarse bajo otro líder. **Puede haber tenido efecto.** |

**Consecuencia [Decisión].** Reintentar solo es seguro porque **toda mutación es idempotente por clave natural** (§9); no por la afirmación «no tuvo efecto». Hay que:

1. En el Bloque 5, el cliente `Remote*Repository` reintenta la **misma** petición (mismo `job_id`) contra el siguiente endpoint dentro de un plazo; solo si se agota devuelve 503 `submission_failed` **incluyendo el `job_id`** (FASE1 §4.3 ya lo incluye), y el contrato dice que el job **puede existir**.
2. Reescribir la docstring de `ClusterUnavailable` y debilitar I7 a: «el cliente nunca recibe 201 sin job persistido; un 503 no garantiza ausencia».
3. `DECISIONES.md`: corregir la decisión nº 2 del Bloque 1. Esto es un cambio justificado por escrito del contrato (la API pública no cambia: sigue siendo 503 con el mismo cuerpo).

---

**Evidencia (entregable 6, clúster real de 5 réplicas sobre `net/http` con WAL en ficheros, `TestHTTPClusterWithoutQuorumRejectsWritesAndRecovers`).** Con 3 de 5 réplicas caídas se enviaron ~100 escrituras a las 2 vivas durante 3 s. En tres ejecuciones: **ninguna** confirmada (2xx); **todas** las respondidas `not_leader` (118, 99 y 97) **jamás aparecieron** después; y las respondidas `no_quorum` con `outcome: unknown` (0, 1 y 1) **sí** aparecieron cuando volvió la mayoría, **una sola vez** cada una (esa réplica seguía siendo líder unos instantes sin mayoría, anexó la entrada sin poder confirmarla y la confirmó al ganar la elección con el log más largo). Esto es Raft correcto, y confirma que el cliente **no puede** interpretar un `503 no_quorum` como «no tuvo efecto». *Mi primera versión de ese test afirmaba lo contrario y fallaba; el error era de la aserción, no del sistema.*

## 12. Cambios a `docs/PROTOCOLO.md` que implica este bloque

| Cambio | Razón |
|---|---|
| Código interno `invalid_transition` (409): `commit` sobre un job `PENDING`, `assign` sobre un job terminal | `FakeCluster` ya distingue `InvalidJobTransition`; el protocolo no lo nombra |
| `GET /v1/status` (rol client): vista **local** de la réplica (`role`, `term`, `leader`, `commit_index`, `last_index`). **Diagnóstico, no contrato v1, no linealizable** | Medir elecciones desde fuera sin escribir |
| Código interno `invalid_command` (422): comando ilegible, tipo desconocido, campos obligatorios vacíos o `error_code` que no es de job | Un comando inválido se confirma igual en el log; debe rechazarse de forma determinista |
| `assign{job_id, worker, from_attempt}`: comando interno de `meta`, sin ruta HTTP | Idempotente por compare-and-set (§9) |
| `no_quorum` se documenta como **resultado desconocido** si viene de una escritura propuesta (§11) | Corrección del Bloque 1 |
| `Seq`, `MatchIndex`, `ConflictIndex/Term` en los mensajes internos de Raft | No son parte de la frontera Python↔Go; se documentan en este archivo, no en PROTOCOLO |
| Ruta interna `POST /raft/v1/message` (rol `node`) | Solo `meta`↔`meta` (sustituye a las dos rutas previstas: las respuestas son mensajes aparte) |
| Códigos de la API de `meta`: `no_quorum` lleva `"outcome":"unknown"` en escrituras; `command_too_large` (413) y `node_unavailable` (503) nuevos; `GET /v1/workers` devuelve `[]` hasta el Bloque 3 | Ver §11 |

---

## 13. Decisiones abiertas (por defecto: lo marcado «Propuesta»)

| # | Pregunta | Propuesta | Alternativa y coste |
|---|---|---|---|
| O1 | Pre-Vote | **No** en este bloque; se mide la elección extra tras F7 | Sí: +~60 líneas y 2 tests; elimina la elección espuria tras reconectar |
| O2 | Lectura para **inferencia** (PROTOCOLO §9, nº 2) | ReadIndex en cada resolución del modelo activo, sin caché | Caché con TTL en la API: menos latencia, pero tras `activate` puede servir el modelo viejo hasta el TTL (viola «cambiar de versión es atómico» visible). Decidir con la medida del entregable 7 |
| O3 | Agrupar propuestas de varias peticiones en un `fsync` | No | Sí si `fsync` > ~10 ms y la carga lo pide |
| O4 | Cabecera de WAL con peer set | Sí | — |
| O5 | `model_id` derivado de `job_id` | Sí | Aleatorio dentro del comando: añade azar al líder; no mejora nada |
| O6 | `at` puesto por el líder | Sí | Hora lógica: pierde legibilidad de los tiempos |
| O7 | Snapshots e InstallSnapshot (entregable 8) | Decidir tras el entregable 7, según plazo | Recortar: el log crece; declarado en DECISIONES |

---

## 14. Qué se apoya en qué (honestidad sobre las fuentes)

**Conferencias adjuntas [Hecho].** Son las páginas-resumen de los capítulos 6, 8 y 9. De ellas se usa solo lo que listan como ideas clave:

- **m09 (Replicación y consistencia):** quórums, linealizabilidad, primario/respaldo, compromisos CAP. Respalda el vocabulario de §8 y §10 (linealizable, CP). No trae el algoritmo Raft.
- **m08 (Nombres y descubrimiento):** distinción nombre/identificador/dirección/incarnación, leases, mapeos obsoletos. Respalda §3 («`node_id` ≠ dirección») y la pista de líder borrada (§10).
- **m06 (Tiempo y causalidad):** relojes de pared frente a orden lógico. Respalda que las marcas de tiempo del estado son informativas y que la safety no usa relojes (§1).

**Falta [Hecho].** El capítulo que trata elecciones y acuerdo (**m07, «Coordinación II — Elecciones y acuerdo»**) no está entre los adjuntos de este bloque; en `CONTEXTO_FASE2.md` §9 se asigna a los Bloques 3, 4 y 6. Es el más cercano a este diseño. Recomiendo adjuntarlo en el próximo mensaje para contrastar §7 antes de escribir el núcleo.

---

## 15. Invariantes y cómo se prueban o se falsarían

**Arnés [Decisión].** `raftsim` ejecuta un **comprobador de invariantes tras cada paso del reloj** (`Advance`), con memoria acumulada de la historia. Todo test de propiedades lo usa.

### 15.1 Los cinco de Raft (figura 3 del artículo)

| # | Invariante | Dónde | Cómo lo comprueba el arnés | Mutante que debe hacerlo fallar |
|---|---|---|---|---|
| R1 | **Election Safety:** a lo sumo un líder por mandato | `Node` (voto, §7) + `votedFor` persistido | Mapa acumulado `mandato → líder`; error si un segundo id aparece en un mandato | Responder `VoteGranted` antes de `Save` + reinicio del votante; o no persistir `votedFor` |
| R2 | **Leader Append-Only:** un líder no borra ni cambia su log | `Node` (rama líder) | Por cada paso, el prefijo del log de cada líder **en el mismo mandato** solo crece | Que el líder aplique la lógica de truncado del seguidor |
| R3 | **Log Matching:** mismo índice y mandato ⇒ mismo log hasta ahí | Regla de consistencia de `AppendEntries` (§7.2) | Comparación por pares de todas las réplicas: si coinciden `(índice, mandato)`, deben coincidir todos los anteriores | Omitir la comprobación de `PrevLogTerm` |
| R4 | **Leader Completeness:** toda entrada confirmada está en el log de todo líder posterior | Restricción de voto (§7) + commit solo del mandato actual (§7) | Registro acumulado de `(índice, mandato, hash)` confirmados; cada líder nuevo debe contenerlos | (i) Votar sin comparar `LastLogTerm`; (ii) confirmar por conteo entradas de mandatos anteriores |
| R5 | **State Machine Safety:** nadie aplica un comando distinto en el mismo índice | `Apply` en orden; commit solo con mayoría persistida | Traza de `Apply(índice, hash)` de todas las réplicas: sin discrepancias | Contar la copia del líder antes del `fsync`, con reinicio del líder |

### 15.2 Propiedades de persistencia y de STORM

| Garantía | Dónde | Prueba | Falsada por |
|---|---|---|---|
| **Persistir antes de responder** (supuesto (b)) | `Node` (§4) | `MemStorage` conoce el prefijo sincronizado; el transporte de test comprueba **al enviar**: `AppendEntriesResp{Success, MatchIndex=m}` ⇒ `m ≤ sincronizado`; `RequestVoteResp{granted}` ⇒ voto persistido. Además, caída con pérdida del sufijo no sincronizado | Invertir el orden `Send`/`Save` |
| Un duplicado no trunca | `AppendEntries` (§7.3) | `simnet` con `Duplicate=1` y jitter | Truncar sin comprobar conflicto |
| Escrituras no se pierden ni duplican en un cambio de líder | `Propose` + comandos idempotentes | Test de líder caído con cliente que reintenta; estado final = una vez | Quitar la idempotencia de `create_job` |
| Líder aislado no confirma | CheckQuorum + commit por mayoría | Aislar al líder, proponer, `Advance`; ninguna réplica aplica esa entrada | Contar la propia copia como quórum |
| Un job `SUCCEEDED` ⇔ su modelo existe | `commit` (una sola aplicación) | Port de los tests de `FakeCluster` + propiedad tras cualquier historia | Crear el modelo en un comando aparte |
| Un solo activo por nombre | Estructura `activeByName` | Propiedad: tras cada `Apply`, ≤ 1 activo por nombre | — (por construcción; el test comprueba que no se introduce otra vía) |
| Fencing por `attempt` | `started/commit/fail` | Port de `test_stale_attempt_*` | Quitar la comprobación de `attempt` |
| Lectura linealizable | `Node.Read` (§8) | `TestReadIndexRejectsStaleHeartbeatAck`, lectura en líder aislado | Servir `Read` sin esperar la ronda |
| WAL: cola vs medio | `FileStorage` (§5) | Tests de §5 | Truncar siempre en el primer CRC malo |

---

## 16. Plan de pruebas (se escriben **antes** que la lógica)

**Semillas.** Cada test de propiedades corre con `seeds = 1..50` y las semillas que fallaron alguna vez (se añaden a una lista fija en el repositorio). Un fallo imprime la semilla y la traza de `simnet`.

| Entregable | Tests (nombre previsto) |
|---|---|
| 2 | `TestSingleLeaderPerTerm`, `TestProgressWithMajority`, `TestIsolatedLeaderCannotCommit`, `TestDivergentLogsRepairedAfterHeal`, `TestLossAndDuplicatesStillConverge`, `TestDuplicateAppendDoesNotTruncate`, `TestCommitIndexUsesLastNewEntry`, `TestOnlyCurrentTermEntriesCommittedByCount`, `TestRestartRecoversTermVoteAndLog`, `TestPersistBeforeRespond`, `TestReadIndexRejectsStaleHeartbeatAck`, `TestFailoverTimeDistribution` (200 semillas: mediana ≤ 1,0 s, máximo ≤ 3 s; **predicciones, no garantías**) |
| 3 | los de §5 |
| 5 | los de `test_fake_cluster.py` y los de contrato de repositorios, uno por uno, más `TestStateMachineDeterministic` (misma historia aplicada en 5 réplicas ⇒ mismo estado) |
| 6 | `httptest`: 401/403, `not_leader` con pista, `no_quorum`, idempotencia de `POST /v1/jobs` (200 con mismo cuerpo, 409 con otro) |
| 7 | en el clúster real (no determinista): conmutación tras F1 en el líder, F5, F6, dos fallos |

**Mutaciones manuales (evidencia para la defensa).** Para cada fila «Mutante» de §15 se aplica el cambio, se ejecuta la batería y se anota **qué test falla**. Si un mutante sobrevive, falta un test. Se archiva en `docs/MUTANTES_BLOQUE_2.md`.

---

## 17. Secuencia de commits (pequeños, en inglés)

1. `docs: add Raft design for meta` (este archivo, tras la aprobación)
2. `test(raft): add simnet harness and invariant checker` (falla: no hay núcleo)
3. `feat(raft): election and replication on MemStorage`
4. `feat(raft): leader no-op, ReadIndex and CheckQuorum`
5. `feat(raft): file WAL with recovery` (+ medida de `fsync`)
6. `feat(meta): deterministic state machine` (+ port de tests Python y alineación de `FakeCluster`)
7. `feat(raft): net/http transport`
8. `feat(meta): HTTP routes of PROTOCOLO §4`
9. `docs: Block 2 cluster experiments` (entregable 7)