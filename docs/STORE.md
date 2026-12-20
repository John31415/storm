# STORM — `store`: blobs replicados (Bloque 4) · borrador para aprobar

Estado: **borrador del 19 dic 2026, antes de escribir código**. Etiquetas: **[Hecho]** leído en el código del bundle; **[Decisión]** propuesta con razón (necesita tu aprobación si está en §0); **[Suposición]** sin verificar; **[Hipótesis]** número inicial que se fija midiendo en el paso 6.

Qué dicen las conferencias (m07, m08, m11) **[Hecho]**: los tres HTML subidos son solo las páginas-resumen de los capítulos 7, 8 y 11, sin el texto de las lecciones. De ahí solo se puede citar: intersección de quórums y safety frente a liveness (cap. 7); identidad lógica ≠ incarnation ≠ dirección y mapeos obsoletos (cap. 8); decisiones durables, replay y mensajes duplicados, snapshots/transferencia de estado (cap. 11). **No** traen factor de replicación, quórum de escritura ni reparación: eso es diseño propio y se justifica aquí. El capítulo 9 (Replicación y consistencia), el más pertinente, no está subido.

---

## 0. Decisiones que necesitan tu aprobación

| # | Decisión | Recomendación | Alternativa y coste |
|---|---|---|---|
| D1 | Escritura: **RF=3 exacto**, sin quórum menor. Un artefacto se acepta con 3 copias confirmadas; con 2 se rechaza | Sí | Aceptar con 2: ya no sobrevive a dos fallos (las dos copias podrían ser justo los dos caídos) |
| D2 | `meta` valida en `commit` que `replicas` tenga ≥ `min_replicas` (3) ids distintos y conocidos. Hoy solo exige `len > 0` | Sí. Cambia el contrato interno de §5.5 y rompe los tests/`LocalSink` que reportan 1 réplica | No validar: «durable» dependería solo de la buena fe del worker |
| D3 | Huérfanos: **limpiar, nunca promover** | Sí | Promover es imposible: las métricas viven solo en el worker que murió |
| D4 | Reparador y reconciliador corren **solo en el líder de `meta`**, sondeando los `store` por HTTP con el token `node` | Sí | Reparador descentralizado en cada `store`: necesita leer el registro de `meta` igualmente y permite dos decisores |
| D5 | Los **datasets** se registran con `replicas` (campo aditivo de `POST /v1/datasets`) y entran en el mismo reparador | Sí | Sin registro, el reparador no sabría qué datasets mantener |
| D6 | Alinear `internal/proto/proto.go` con el servidor **antes** de añadir tipos (commit aparte, solo mover/borrar tipos) | Sí, pero solo si puedes correr `go build ./... && go test ./...` tras el commit | Seguir con tipos propios en el agente: tres paquetes más con tipos duplicados |
| D7 | Tras agotar `upload_deadline_ms` el worker hace `fail artifact_upload_failed` (el job pasa a `FAILED`; ya es el comportamiento y está en PROTOCOLO §8) | Mantener | Abandonar el attempt sin `fail` para reintentar: más robusto ante ≥3 fallos de `store`, pero oculta el error al cliente |
| D8 | Datasets a un directorio **escribible** (`/data/dscache`) en vez de `/data/datasets` | Necesario (ver §1) | — |

---

## 1. Hechos del repo que condicionan el diseño

- **[Hecho]** `scripts/cluster_up.sh:61` monta `$PWD/datasets:/data/datasets:ro` y `STORM_DATASETS_ROOT=/data/datasets`. El runner lee `dataset_path` relativo a esa raíz. Con `:ro` el worker no puede materializar ahí. **Cambio:** `STORM_DATASETS_ROOT=/data/dscache` (volumen del nodo) y el montaje `ro` pasa a `/seed/datasets`, solo para la herramienta de carga (§7).
- **[Hecho]** `State.commit` guarda `art.Replicas` tal cual; `worker_server.go:234` solo exige `len(a.Replicas) > 0`. `Model.Artifact.Replicas` es hoy el único registro de réplicas; los datasets no tienen ninguno.
- **[Hecho]** `internal/worker/agent.go` ya depende de `ArtifactSink.Put(ctx,key,localPath)` y `DatasetSource.Materialize(ctx,DatasetRef)`; `agent.go:379` ya hace `fail artifact_upload_failed` si `Put` falla. No hay que tocar el agente para cambiar de sink.
- **[Hecho]** `ValidKey` vive en `internal/worker/local.go`. `store` la necesita: se mueve a `internal/store` y el worker la importa.
- **[Hecho]** `config.go` ya exige para `store`: `STORM_STORE_PEERS` con el nodo propio y los tres tokens. `cmd/store/main.go` solo llama `service.Main` sin rutas.
- **[Hecho]** `trainer.py:37` carga con `pd.read_csv`: de momento todo dataset es CSV. **[Suposición]** `format` no cambia la ruta de lectura; se confirma en `load_dataset` antes del paso 3.
- **[Hecho, riesgo]** El bundle **no trae `go.mod`**, y `internal/raft` solo contiene `types.go`. Con este bundle no se compila `meta`. Además el sandbox **no tiene Go** (`go: command not found`, `apt` no encuentra `golang-go`). Todo el código de este bloque lo escribo **sin compilarlo**; lo compilas tú. Ver §12.

---

## 2. Qué se replica y quién es autoridad

| Dato | Autoridad | Copias | Consistencia |
|---|---|---|---|
| Contenido del blob | Ninguna: es inmutable y se verifica por checksum | 3 `store` (de 5) | Cualquier réplica con checksum correcto sirve. **No hace falta consenso para leer contenido.** Una réplica «atrasada» no existe: o tiene los bytes correctos o no los tiene |
| Registro «qué `store` tiene el blob K» | `meta` (Raft) | 1 entrada por blob, replicada en 5 `meta` | Lineal. Aquí vive la decisión de durabilidad |
| Orden de elección de réplicas | El cliente (worker, `blobctl`, luego `api`) | — | Sin estado compartido |

**[Decisión] Inmutabilidad + registro por Raft** es el diseño: el contenido nunca necesita acuerdo (m07: el acuerdo se reserva para lo que cambia); solo el registro de réplicas, que sí cambia (reparación), pasa por Raft.

---

## 3. Cuándo un artefacto es durable

**Definición.** Un artefacto es *durable* cuando: (a) ≥3 `store` distintos respondieron `201`/`200` **después** de `fsync` + publicación atómica, y (b) un comando Raft `commit` (aplicado en ≥3 `meta`) registró esas réplicas con ≥ `min_replicas`.

| Instante del fallo | Estado | Consecuencia |
|---|---|---|
| Antes de 3 confirmaciones | Blobs sueltos | Sin commit: el job no tiene modelo. Los blobs son huérfanos (§9) |
| 3 confirmaciones, antes de que `commit` se aplique | Blobs sueltos | Igual. El worker repite el `commit` idempotente; si el worker murió, expira el lease, `attempt+1`, y los blobs del attempt viejo se limpian |
| `commit` aplicado | **Durable** | Sobrevive a cualquier par de fallos de `store`/nodo (§6) |
| `commit` aplicado y luego cae 1 de las 3 réplicas | Sub-replicado, aún legible | El reparador restaura RF=3 (§8). Mientras tanto, 2 fallos más no están cubiertos: **límite declarado** |

**Qué no cubre:** `meta` registra lo que el worker *dice* que confirmó; solo comprueba cantidad y que los ids existan. El reparador y el sondeo de §8 detectan una afirmación falsa (réplica registrada que no existe) y la corrigen; no la evitan.

---

## 4. Escritura

**[Decisión] Algoritmo del cliente** (lo implementa `internal/worker/storeclient.go`; el `api` de Python lo reimplementa en el Bloque 5 con el mismo orden y los mismos plazos):

1. Calcular el checksum SHA-256 y el tamaño del fichero local.
2. Orden de candidatos: **nodo propio primero**, el resto por `sha256(key ‖ node_id)` ascendente (rendezvous, determinista, sin estado). Razón: el fichero ya está local, el primer PUT no cruza la red; el resto reparte la carga sin coordinación.
3. Lanzar PUT a los 3 primeros en paralelo (`X-Checksum`, cuerpo binario). Cada `201`/`200` cuenta como confirmación. Un `409 blob_conflict` es **error definitivo** (la clave existe con otro contenido: no puede pasar con la clave `models/{job}/{attempt}/…` salvo bug) y aborta.
4. Por cada fallo (red, timeout, 5xx, `422 checksum_mismatch`), pasar al siguiente candidato **hasta tener 3** o agotar los 5.
5. Con 3 confirmaciones → devolver `Artifact{replicas: [...]}`. Con menos tras `upload_deadline_ms` → error → el agente hace `fail artifact_upload_failed` (D7).

**¿RF=3 exacto o quórum menor? [Decisión D1] RF=3 exacto.** Razón: el objetivo es sobrevivir a dos fallos. Con `W<3`, las dos únicas copias podrían estar en los dos nodos que caen. Con dos fallos simultáneos quedan 3 nodos vivos, y 3 copias caben exactamente ahí, así que **exigir 3 no cuesta disponibilidad bajo el fallo de nivel 2**. Coste real: con ≥3 `store` inalcanzables (fuera de la garantía) no se pueden crear artefactos nuevos (D7). Los artefactos ya durables siguen legibles si queda una copia.

**Idempotencia.** Reintentar el PUT de la misma clave y mismo checksum devuelve `200`. Un worker que repite todo el `Put` tras un fallo no duplica nada.

---

## 5. Lectura

**[Decisión]** Cualquier cliente prueba las réplicas registradas (orden: propio primero, luego rendezvous), `GET` con verificación; el primer cuerpo cuyo SHA-256 coincide con el checksum de `meta` gana. Un `404`, un error de red o `blob_corrupt` pasan a la siguiente. Si ninguna sirve → error `blob_unavailable`.

- Verificación **en el `store`** antes de servir (recalcula el hash; no sirve bytes sin comprobar) **y** en el cliente (extremo a extremo: m11 insiste en no confiar en el camino).
- **Datasets en el worker** (`StoreDatasets.Materialize`): descarga a `/data/dscache/<id>/<hex-checksum>` con temporal + `fsync` + `rename`. Si el fichero ya existe y su hash coincide, no descarga (caché por contenido: no puede estar obsoleta). Devuelve la ruta relativa a `STORM_DATASETS_ROOT`.

---

## 6. Fallos de dos `store` o dos nodos

Blob con réplicas `R` (3 nodos de 5). Un nodo caído arrastra su `store`, `meta`, `worker` y `api`.

| Par caído | ¿Legible? | ¿Escribible? | Qué hace el sistema |
|---|---|---|---|
| 2 de las 3 réplicas de K | Sí (1 copia) | Sí: quedan 3 nodos, justo para RF=3 | Reparador copia a los 2 nodos vivos restantes |
| 1 réplica + 1 nodo no réplica | Sí (2 copias) | Sí | Reparador copia a 1 |
| 2 nodos no réplica | Sí (3 copias) | Sí | Nada que reparar |
| Líder de `meta` + réplica | Sí | Sí tras elección (~0,65 s medido en B2) | El reparador se reanuda en el líder nuevo; la gracia de §8 se reinicia |
| Worker que sube + 1 `store` | Sí | El attempt siguiente reintenta | Blobs del attempt viejo → huérfanos |

**Safety (I4/I7) frente a liveness:** perder copias nunca corrompe nada; lo único que se pierde es *tiempo hasta RF=3*. Un tercer fallo dentro de esa ventana puede perder el blob: **límite honesto**, la ventana se mide en el paso 6.

---

## 7. Núcleo `internal/store`

Layout en `Root/blobs/<key>`. **[Decisión, corrige el borrador]** Cada fichero lleva una **cabecera fija de 83 bytes** (`STORMBLOB1\n` + `sha256:<64 hex>` + `\n`) seguida del cuerpo. Razón: sin un checksum registrado en disco el `store` no podría detectar corrupción tras un reinicio (una caché en memoria se pierde), y un fichero auxiliar aparte no se puede publicar atómicamente junto al blob. Con la cabecera, `link` publica checksum y cuerpo a la vez. `Stat` e `Inventory` leen solo la cabecera (baratos); `Get` recalcula el cuerpo completo.

**[Decisión] Publicación sin sobrescritura:** escribir `…/.tmp-<rand>`, `fsync` del fichero, `os.Link(tmp, dst)` (falla atómicamente con `EEXIST`, así que **dos PUT concurrentes con contenido distinto nunca se pisan**), `os.Remove(tmp)`, `fsync` del directorio. `rename` (como hace hoy `LocalSink`) sobrescribiría en silencio; por eso `link`. Solo Linux/ext4-overlay, igual que el resto.

**Puntos de caída que los tests inyectan** (`Hooks.At(punto) error`, no-op en producción):

| Punto | Estado en disco al reiniciar | Resultado esperado |
|---|---|---|
| P1 a mitad de la copia del cuerpo | `.tmp-*` parcial | Limpiado al arrancar; GET → 404 |
| P2 tras escribir, antes de `fsync` | `.tmp-*` | Igual |
| P3 tras `fsync`, antes de `link` | `.tmp-*` completo | Limpiado (el cliente no recibió 201; reintenta) |
| P4 tras `link`, antes de `remove(tmp)` | `dst` completo + `.tmp-*` | `dst` válido; `.tmp-*` limpiado |
| P5 tras `link`/`remove`, antes de `fsync` del dir | `dst` puede no existir tras un fallo de energía | Aceptable: el cliente no recibió 201 |
| P6 respuesta `201` perdida | `dst` completo | El reintento recibe `200` (idempotente; F8) |

Al arrancar, se borran todos los `.tmp-*` (ningún escritor activo). **[Suposición]** `kill -9` de Docker no pierde páginas del SO, así que P5 solo se prueba por inyección, no en el clúster.

**GET con verificación:** recalcula SHA-256; si ≠ checksum esperado → `500 blob_corrupt` y el fichero se renombra a `.corrupt-<n>` (desaparece del inventario, el reparador lo ve como ausente). **Límite declarado:** la corrupción silenciosa de un blob *no leído* no se detecta (no hay scrub en segundo plano en el Bloque 4; el inventario usa solo la cabecera). Si sobra tiempo: scrub lento; si no, queda como deuda.

---

## 8. Rutas de `cmd/store` (enmiendas a PROTOCOLO §6)

| Ruta | Rol | Notas |
|---|---|---|
| `PUT/GET/HEAD /v1/blobs/{key}` | ver abajo | Como §6: `201/200/409 blob_conflict/422 checksum_mismatch/404 blob_not_found`. Se añade `500 blob_corrupt` |
| `DELETE /v1/blobs/{key...}` | `node` | Exige `X-Checksum`; si no coincide → `409 blob_conflict`; éxito → `204`. Solo lo usa el reconciliador |
| `POST /v1/pull/{key...}` | `node` | **[Cambia el borrador: Go 1.22 no admite sufijo tras `{key...}`]** Cuerpo `{"from":"n3","checksum":"sha256:…"}`. El `store` descarga de `from` (debe estar en `STORM_STORE_PEERS` y no ser él mismo), y `Put` verifica el checksum sobre los bytes recibidos: un origen corrupto o equivocado nunca deja un blob. `201/200/409 blob_conflict/422 checksum_mismatch/502 source_unavailable` |
| `GET /v1/inventory[?prefix=]` | `node` | `{"node_id","blobs":[{"key","size","checksum","age_ms"}]}`. `age_ms` lo calcula **el propio `store`** con su reloj (no se comparan relojes entre nodos) |

Roles (aclaración de PROTOCOLO §2): `worker` puede **PUT** `models/*` y **GET** `datasets/*` y `models/*`; `client` puede PUT/GET `datasets/*` y GET `models/*` (el `api` sirve inferencia en el Bloque 5); `node` puede todo lo de arriba. Cualquier otra combinación → `403`.

**Herramienta de carga:** `cmd/blobctl` (`put|get|head|ls` con el mismo cliente RF=3) para sembrar datasets y los experimentos del paso 6. Es el equivalente Go temporal del `api` Python del Bloque 5, que implementará el algoritmo de §4. **[Suposición]** Registrar el dataset en `meta` con `replicas` lo hace `blobctl` llamando a `POST /v1/datasets` (rol `client`).

---

## 9. `meta`: registro de réplicas

- **Entidades:** `Dataset.Replicas []string` (nuevo, aditivo, JSON `replicas`; `POST /v1/datasets` lo acepta, ≥ `min_replicas`). `Model.Artifact.Replicas` ya existe.
- **Validación (D2):** en `commit` y en `POST /v1/datasets`: `len(set(replicas)) ≥ min_replicas`, todos en la membresía estática. Código nuevo `422 insufficient_replicas`. `STORM_META_MIN_REPLICAS` (por defecto 3; los tests del `meta` existentes pasan 1 explícitamente).
- **Comando nuevo** `set_replicas{kind: "model"|"dataset", id, expect: [..], replicas: [..]}`: **compare-and-set** sobre el conjunto (ordenado). Si el conjunto actual ≠ `expect` → `409 replicas_conflict` (un reparador con vista vieja no pisa); si ya es igual a `replicas` → éxito idempotente. Permite `len ≥ 1` (la reparación pasa por estados intermedios). No toca estado de jobs ni el puntero activo.
- **Lectura del registro** para el reparador: el líder usa el estado aplicado tras un ReadIndex (ya existe el mecanismo).

---

## 10. Reparador (líder de `meta`, reloj inyectado)

**[Decisión D4]** Un bucle `repair_tick` junto al `sched_tick` del scheduler; solo actúa si es líder. Pasos por ciclo:

1. **Sondeo:** `GET /v1/inventory` a los 5 `store` (timeout 1 s). Un `store` que no responde queda `unreachable` desde su primer fallo; `reachable` otra vez al primer éxito.
2. **Estado de cada réplica registrada** `(blob K, nodo N)`:
   - *confirmada* si N está `reachable` e `inventory[N]` contiene K con el checksum registrado;
   - *perdida ya* si N está `reachable` y K falta o su checksum difiere (no hay razón para esperar);
   - *dudosa* si N está `unreachable`; pasa a *perdida* tras `store_grace_ms` **medido por el líder** desde el primer fallo.
3. **Plan puro** `PlanRepair(registro, inventarios, now) → []Action` (sin red ni reloj: se prueba con tablas y propiedades). Para cada blob con `|confirmadas| < 3` y algo *perdido*: origen = una confirmada; destinos = `3-|confirmadas|` nodos `reachable` que no estén en el registro, por rendezvous; si no hay origen → acción `lost` (métrica y log `error`, nada más).
4. **Ejecución:** `POST …/pull` al destino con tope `repair_parallel` (2). Cada copia verificada → `set_replicas(expect=R, replicas=confirmadas ∪ copiadas)`. **Los miembros dudosos/perdidos solo se sacan del registro cuando el conjunto resultante llega a 3**; si no llega, se quedan registrados (por si el nodo vuelve: F2).
5. **Nunca se borra** una réplica registrada. Si un nodo que se creía perdido vuelve y su copia ya no está registrada, es un *excedente*: se tolera y se cuenta (`surplus`). Deuda: no se recolecta.

**Un líder nuevo reinicia las observaciones de `unreachable` a `now`** (igual que `lastSeen` en el Bloque 3): una elección no cuenta contra la gracia. Efecto: tras elegir líder, la reparación espera al menos `store_grace_ms`.

**Sobrecarga/backpressure:** `repair_parallel` y un tope de bytes por ciclo evitan que una reparación masiva sature el nodo (F16). Entra en la ficha de defensa.

---

## 11. Reconciliador de huérfanos (mismo bucle)

**[Decisión D3] Se limpia, no se promueve.** Orden obligatorio: **inventario primero, registro después** (así un blob subido *antes* del inventario cuyo commit se aplica *después* del registro leído es protegido por la regla de estado de abajo, no por azar).

Para cada clave K en algún inventario, con `age_ms ≥ orphan_grace_ms`:

| K | Condición | Acción |
|---|---|---|
| Registrada (algún `Model.Artifact.Key` o `Dataset.blob_key`) y el nodo está en el registro | — | nada |
| Registrada, nodo **no** está en el registro | Excedente | nada (contar) |
| `models/{job}/{attempt}/…` no registrada | job desconocido | `DELETE` |
| ídem | job `SUCCEEDED` o `FAILED` | `DELETE` |
| ídem | job `PENDING/RUNNING` y `attempt < attempt actual` | `DELETE` (fencing: ese attempt ya no puede hacer commit) |
| ídem | job no terminal y `attempt == actual` | **conservar** (en vuelo) |
| `datasets/{id}/…` no registrada | dataset sin registrar tras `dataset_orphan_grace_ms` | `DELETE` |
| Otras claves | — | ignorar y registrar en log |

El `DELETE` lleva el checksum del inventario (no borra un blob distinto que haya aparecido en medio). **Control positivo previsto** (lección del Bloque 3): el experimento crea a propósito un blob huérfano con `blobctl put` y comprueba que el contador pasa de 0 a 1 y vuelve a 0; un contador que solo ve ceros no prueba nada.

---

## 12. Parámetros iniciales **[Hipótesis]**

Todos por entorno (`STORM_STORE_*`, `STORM_META_REPAIR_*`), fijados en `cluster_env.sh` (también cierra la deuda 2 del Bloque 3).

| Parámetro | Valor | Razón (provisional) y cómo se falsa |
|---|---|---|
| `store_rpc_timeout_ms` (HEAD, inventario) | 1000 | Igual que `HTTPMeta`. Falso si un `store` sano excede 1 s con carga |
| `store_transfer_timeout_ms` (PUT/GET/pull) | 60 000 | El mayor dataset pesa 123 MB (`digit-recognizer`; `ag-news` 35 MB). `httpx.Serve` fija `ReadTimeout` 30 s para peticiones de control; el handler de PUT lo amplía por petición con `ResponseController.SetReadDeadline`. Se falsa si un PUT de 123 MB tarda más de 60 s en el clúster (a medir). Tope de blob `STORM_STORE_MAX_BLOB_MB` 512 |
| `upload_deadline_ms` | 30 000 | Cubre 5 intentos secuenciales; muy por debajo de `max_attempts × lease` |
| `scan_ms` | 2000 | 5 peticiones cada 2 s; fija la latencia mínima de detección |
| `store_grace_ms` | 5000 | Se parece a `worker_self_ms`. Menor ⇒ copias de más cuando un `store` solo reinicia (F2); mayor ⇒ ventana de vulnerabilidad más larga. **Se fija con el tiempo medido de reinicio de `store` (paso 6)** |
| `repair_parallel` | 2 | Evitar saturar 2 CPU / 2,5 GB por nodo |
| `orphan_grace_ms` (modelos) | 30 000 | Defensa en profundidad; la regla de estado ya protege el attempt vigente |
| `dataset_orphan_grace_ms` | 600 000 | Debe superar con holgura subida + registro del `api`. **[Suposición]** una carga tarda segundos |
| `min_replicas` | 3 | D1/D2 |

**Ventana de vulnerabilidad estimada** tras perder una réplica: `store_grace_ms + scan_ms + tiempo de copia` ≈ 7 s + copia (cota inferior; se mide).

---

## 13. Invariantes y qué test los falsaría

| # | Invariante | Dónde vive | Test que la falsaría |
|---|---|---|---|
| I1 | Una clave nunca tiene dos contenidos en un `store` | `internal/store` (`link`) | 50 PUT concurrentes de 2 contenidos a la misma clave con `-race`: exactamente un contenido gana, el otro recibe `409` |
| I2 | Un blob visible está completo y su SHA-256 es el aceptado | `internal/store` | Inyección en P1–P6 (§7): tras «reiniciar», GET devuelve 404 o el contenido íntegro, nunca parcial |
| I3 | Un GET nunca devuelve bytes con checksum distinto | `internal/store`, cliente | Voltear un byte del fichero: GET → `500 blob_corrupt`, el cliente pasa a otra réplica |
| I4 | `Model` existe ⇒ al commit tenía ≥3 réplicas distintas registradas | `State.commit` + validación | Commit con 2 réplicas → `422 insufficient_replicas`; mutante: quitar la validación y comprobar que el test falla |
| I5 | `set_replicas` es CAS e idempotente | `State.setReplicas` | Dos `set_replicas` concurrentes con el mismo `expect`: uno gana, el otro `409`; repetir el ganador: éxito |
| I6 | Reparación converge a RF=3 si hay ≥1 copia confirmada, ≥3 `store` alcanzables y no hay más fallos | Reparador | Simnet + reloj manual: matar 2 réplicas, avanzar N ticks, comprobar 3 copias verificadas. **Es liveness: se acota con N, no se promete** |
| I7 | El reparador y el reconciliador nunca borran una réplica registrada ni el blob del attempt vigente de un job no terminal | `PlanRepair`, `PlanOrphans` | Propiedad con semillas sobre registros/inventarios aleatorios; mutante: invertir la condición de `attempt == actual` |
| I8 | Un attempt obsoleto no puede registrar réplicas | Fencing (ya hecho, B3) | Ya cubierto; se repite sobre el flujo con `store` |
| I9 | Ningún líder viejo repara con vista vieja | CAS de I5 + Raft | Dos líderes simulados con vistas distintas: el segundo recibe `replicas_conflict` |

---

## 14. Predicciones (se fijan antes del paso 6; aquí solo las afirmaciones)

Se escribirán con números antes de ejecutar, sin ajustarlas después. Afirmaciones a falsar: (1) tras un commit y la caída de 2 de las 3 réplicas, el artefacto sigue legible desde la tercera; (2) el reparador devuelve RF=3 en ≈ `store_grace_ms + scan_ms +` copia, y ese tiempo crece al sumar una elección si el líder cae a la vez; (3) un `kill -9` del worker a mitad de subida deja huérfanos y el reconciliador los limpia sin tocar el blob del attempt 2; (4) con 2 `store` caídos un job nuevo termina `SUCCEEDED` con 3 réplicas en los 3 nodos vivos; (5) F2 de un `store` con reinicio < `store_grace_ms` no provoca copias.

---

## 15. Secuencia de commits (cada uno compila y pasa tests; **tú ejecutas `go build ./... && go test -race ./...`**)

0. `fix(env)`: `cluster_env.sh` fija `STORM_WORKER_*`, `STORM_META_*` y `STORM_DATASETS_ROOT=/data/dscache` (+ montaje `ro` a `/seed/datasets`).
0b. `refactor(proto)` (solo si apruebas D6).
1. `docs: STORE.md`.
2. `test(store)`: tests del núcleo primero, incluidos P1–P6 e I1–I3.
3. `feat(store)`: núcleo y rutas.
4. `feat(worker)`: `StoreSink`, `StoreDatasets`, `blobctl`; `feat(meta)`: `min_replicas`, `Dataset.Replicas`, `set_replicas`.
5. `feat(meta)`: `PlanRepair`/`PlanOrphans` y el bucle; tests sobre simnet.
6. Campaña del paso 6 con predicciones fijadas antes.

## 16. Riesgos para el plazo y el doble fallo

- **Sin compilador en el sandbox:** cada commit puede traer errores de compilación que solo verás tú. Mitigación: commits pequeños, código en un solo paquete por commit, y me pegas la salida de `go build`/`go vet`/`go test` para corregir al instante.
- **Bundle incompleto** (sin `go.mod`, `internal/raft` casi vacío): necesito `go.mod` y la lista de `internal/raft/` para no suponer firmas.
- **Plazo (22 dic, 3 días):** el paso 6 depende de un clúster que ejecutas tú. Si el tiempo aprieta, recortables en orden: scrub, tope de bytes por ciclo, `surplus`. **No recortables:** D1, D2, I1–I5, I7, el control positivo de huérfanos y las predicciones previas.
- **Deudas heredadas que este bloque no cierra:** snapshots de `meta` (el log crece más con `set_replicas`), `api` Python sin integración (Bloque 5), consulta al profesor sobre subir datasets a `store`.


---

# Estado final del Bloque 4 (20 dic 2026)

Este apartado completa el borrador. Donde discrepe del texto anterior, **manda este apartado**.

- **D1–D8:** aprobadas «todo como recomiendas». **D6 (alinear `internal/proto/proto.go`) NO se ejecutó**: sigue siendo deuda (el agente y `meta` siguen usando tipos propios).
- **Cabecera de 83 bytes** en cada fichero de blob (corrige §7 del borrador, que proponía recalcular el checksum con una caché).
- **`POST /v1/pull/{key...}`** (no `/v1/blobs/{key}/pull`); `DELETE` responde `204`.
- **Ruta del reparador:** `Tick` → ReadIndex de comprobación de liderazgo → inventario de los 5 `store` → lectura del registro (después del inventario) → `PlanRepair` y `PlanOrphans` → copias con tope `Parallel` → `set_replicas` CAS → borrados con tope. `Run` espera `NextWait`: 200 ms si el último tick reparó algo y queda trabajo; si no, 2 s.
- **Orden de reparación:** por riesgo (menos copias confirmadas primero). Cambio posterior a la medida (adenda de `EXPERIMENTOS_BLOQUE_4.md`).
- **Parámetros fijados (§12):** `STORM_STORE_RF`=3, `STORM_STORE_TRANSFER_TIMEOUT_MS`=60000 (el mayor dataset, 123 MB, se sembró en ≈ 1,8 s), `STORM_STORE_UPLOAD_DEADLINE_MS`=30000, `STORM_STORE_RETRY_MS`=500, `STORM_META_MIN_REPLICAS`=3, `STORM_META_REPAIR_TICK_MS`=2000, `STORM_META_STORE_GRACE_MS`=5000, `STORM_META_REPAIR_BUSY_MS`=200, `STORM_META_REPAIR_PARALLEL`=2, `STORM_META_ORPHAN_GRACE_MS`=30000, `STORM_META_DATASET_ORPHAN_GRACE_MS`=600000. Los de `cluster_env.sh` se fijan en los 5 nodos.
- **Medido:** ventana de vulnerabilidad tras perder una réplica = 6,5–8,1 s (R1/R2 tras el cambio); con 2 nodos incluido el líder, 7,9–8,5 s (R3 tras el cambio).
- **Fuera del alcance probado:** partición de red con `store`, tres fallos de `store`, excedentes, caché de datasets, scrub.
