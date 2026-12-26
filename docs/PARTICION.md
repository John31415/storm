# STORM — Partición y heal (F5, F6, F7)

Escrito ANTES de la campaña del Bloque 6. Etiquetas: **[Código]** leído en el fuente (no ejecutado),
**[Medido]** en un bloque anterior, **[Decisión]** fijado aquí, **[Suposición]** por comprobar.

## 1. Alcance

| Caso | Partición | Posición del líder de `meta` |
|---|---|---|
| F5-f | 4 \| 1 | en la mayoría (se aísla un seguidor) |
| F5-l | 4 \| 1 | aislado |
| F6-M | 3 \| 2 | en la mayoría |
| F6-m | 3 \| 2 | en la minoría |

- 3 | 1 | 1 equivale a dos nodos caídos visto desde la mayoría. 2 | 2 | 1 (sin grupo de 3) queda fuera del nivel 2.
- **No se prueba** la partición unidireccional (cap. 10 §14) ni una partición por proceso: `docker network`
  corta nodos enteros en los dos sentidos. Se declara.
- El cliente puede alcanzar **ambos lados**. Es el caso difícil; el arnés lo observa con `docker exec`.

**[Decisión]** `meta` es CP. La disponibilidad se declara **por operación**, no por sistema (cap. 9 §27 y §30).

## 2. Contrato por operación

| Operación | Mayoría | Minoría |
|---|---|---|
| `GET /datasets`, `/jobs`, `/models`, `/workers` | correcta (linealizable) | 503 `cluster_unavailable` tras ≤ 5 s (ver H6-1) |
| `POST /jobs`, `POST /datasets`, `deploy` | correcta; puede esperar una elección | 503; no se aplica nada |
| Inferencia con vista del puntero | correcta | versión vista ≤ 30 s desde la última lectura buena; después 503 inmediato |
| Inferencia sin vista previa | correcta | 503 |
| `GET /inference/stats` | 200 con `X-Storm-Stats-Missing` = nodos del otro lado | 200 con los del otro lado en la cabecera |

## 3. Qué hace cada componente

**`meta`, mayoría.** Si tenía el líder, sigue. Si no, elige otro (mediana 0,64–0,66 s al matar un líder [Medido B2];
en partición no medido). El líder nuevo reinicia la liveness y concede un lease completo [Código/Medido B3].

**`meta`, minoría.** Un líder aislado abdica por CheckQuorum (mediana 0,54 s, máx. 0,91 s [Medido B2]). Hasta entonces
puede anexar entradas que nunca se comprometen: ningún nodo de la mayoría las tiene, así que no puede ser líder con
ellas y se truncan al reparar. `heartbeat` y `claim` usan ReadIndex: un líder depuesto no renueva leases [Código].
Los seguidores aislados siguen llamando a elecciones e inflan su `term` (no hay Pre-Vote).

**Reparador y reconciliador.** Cada tick empieza con una lectura ReadIndex; sin quórum no sondea, no copia ni borra
[Código: `Repairer.Tick`]. En la mayoría, tras 5 s de gracia copia los blobs a `store` alcanzables y hace CAS.

**`worker`, minoría.** Sin ack del líder, a los 5 s (`worker_self_ms`) mata el runner y deja de estar registrado.
No puede reclamar trabajo. **Ver H6-3: hoy esos 5 s no están garantizados.**

**`worker`, mayoría.** Los jobs de la minoría se reasignan con `attempt+1` al vencer el lease (7 s). Con 3 nodos hay
exactamente 3 `store`: RF=3 cabe justo.

**`store`.** No toma decisiones. En la minoría conserva sus blobs y solo alcanza ≤ 2 réplicas, así que no se puede
completar una subida: `dataset_upload_failed` / `artifact_upload_failed`. En la práctica el `api` de la minoría falla
antes, en el pre-chequeo contra `meta`, y el worker se autoexpira antes del plazo de subida (30 s).

**`api`, minoría.** Sigue vivo. `MetaClient`: el `meta` local responde `not_leader`; los inalcanzables dan error de
red. Las escrituras acaban en 503 con «resultado desconocido» aunque no se haya enviado nada (H6-6): es
conservador, no incorrecto. La inferencia sigue §13.5 del protocolo.

## 4. Heal (F7): qué se reconcilia

| Estado | Cómo converge | Quién | Criterio comprobable |
|---|---|---|---|
| Log de `meta` | la minoría adopta el `term`, trunca lo no comprometido y recibe lo que falta | Raft | 5 `last_applied` iguales |
| Workers | `register` nuevo con `incarnation+1` | agente | 5 `ALIVE`; incarnation de la minoría crece |
| Réplicas registradas | ya movidas por el reparador; no se deshace | líder | cada blob con 3 copias confirmadas |
| Copias antiguas en la minoría | quedan como **excedentes**; no se borran | nadie | `surplus` > 0 en `repair_scan` |
| Blobs de attempts obsoletos | borrados (`stale_attempt` / `job_terminal`, edad ≥ 30 s) | reconciliador | 0 tras un tick |
| Blobs de dataset sin registrar | borrados a los 10 min | reconciliador | no se espera en la campaña |
| Puntero activo en el `api` aislado | la **siguiente petición** lanza el sondeo | `DeploymentService` | ver H6-7 |

## 5. Invariantes

| # | Invariante | Dónde | Cómo se falsaría |
|---|---|---|---|
| P1 | La minoría no confirma ninguna escritura | quórum de Raft | un id enviado solo a la minoría aparece en el estado tras el heal, o la minoría devuelve 2xx a una escritura |
| P2 | A lo sumo un modelo por job | `Commit` en `meta`, fencing `(attempt, incarnation)` | dos modelos para un `job_id`, o un commit de attempt viejo aceptado |
| P3 | El runner aislado muere antes de que el líder pueda reasignar | agente: `armLeaseLocked`, `self < lease` | `TestSelfLeaseExpiresWhileHeartbeatHangs`; en el clúster, `runner_killed` posterior al `assign` con `attempt+1` |
| P4 | Partiendo de 3 réplicas sanas, todo blob registrado tiene ≥ 1 copia en la mayoría | RF=3 con minoría ≤ 2 (palomar) | un `get` falla en la mayoría |
| P5 | El reconciliador nunca borra una copia registrada y correcta | `PlanOrphans` | `orphan_deleted` de una clave registrada con su checksum |
| P6 | El puntero servido por la minoría se leyó bien hace ≤ 30 s | `DeploymentService._current` | una inferencia 200 pasados 30 s de la última lectura buena |
| P7 | Tras el heal, el sistema converge (§4) sin intervención | Raft, agente, reparador | algún criterio de §4 sin cumplirse a los 60 s (datasets huérfanos aparte) |

P2 no depende de P3: si P3 falla se desperdicia CPU y dos runners trabajan a la vez, pero solo el attempt vigente
puede confirmar y cada attempt escribe en su propia clave.

P4 **no** vale si el registro ya estaba degradado por un fallo anterior.

## 6. Hallazgos de la lectura del código (antes de medir)

| # | Hallazgo | Estado | Consecuencia y propuesta |
|---|---|---|---|
| H6-1 | El timeout de `http.client` no cubre la resolución DNS; un DNS lento rompería el plazo de 5 s de `MetaClient` | [Medido: refutado aquí] El nombre inalcanzable falla en 1–10 ms (`EAI_AGAIN`) | Sin cambios. Vale para este entorno |
| H6-2 | `network disconnect` (F5) deja el nodo sin red y sin resolver **su propio** alias: no habla con su `meta` ni su `store` | [Medido: confirmado] | `f5_partition.sh` **no es una partición**. F5 se hace como `f6_partition.sh "n5" "n1,n2,n3,n4"` |
| H6-3 | `Agent.Tick` comprobaba la autoexpiración solo al empezar; `Heartbeat` y `Claim` son síncronos (5 endpoints, 1 s cada uno), así que con red colgada el runner podía sobrevivir al lease de 7 s | [Test: reproducido y **corregido**] `TestSelfLeaseExpiresWhileHeartbeatHangs` | Vigilante `clock.AfterFunc` rearmado en cada ack (`armLeaseLocked`), independiente de `Tick`. **No medido aún en el clúster** (§8.6) |
| H6-4 | El cliente de B5 conmuta solo ante error de conexión: apuntando a un `api` de la minoría recibe 503 y no cambia de nodo | [Código], **corregido** en el cliente del arnés (`failover_503`), no medido aún | Salta ante 503 solo en peticiones seguras de repetir (`POST /jobs` exige `Idempotency-Key`), una ronda como máximo. El servidor y el contrato no cambian. Límite: un `deploy` repetido puede pisar otro concurrente posterior |
| H6-5 | `Repairer.Tick` espera a todas sus copias (`wg.Wait`). Una copia colgada (F3 congelado, F4) detiene sondeo y reparación hasta 65 s por origen | [Código] | Medir en F3/F4 antes de tocarlo |
| H6-6 | Un error de DNS o de ruta marca la escritura como «resultado desconocido» | [Código]; [Medido] que el error en partición es de DNS, no `ConnectionRefused` | Conservador. Se declara |
| H6-7 | En modo degradado la petición decide antes de que acabe el sondeo. Tras un corte > 30 s, la primera inferencia después del heal (por modelo y `api`) da 503 | [Código] | Predicción de F7; se corrige solo si molesta |
| H6-8 | Dentro de una partición F6 la interfaz es `eth1`; `tc ... dev eth0` falla. Tras el heal vuelve a `eth0` | [Medido: confirmado] | No combinar netem con F6; cada escenario parte de `cluster_fresh` |
| H6-9 | Sin quórum, cada petición retiene un hilo hasta 5 s; las rutas son síncronas y la inferencia cacheada hace cola | [Medido] `S2.1`: p95 36,1–36,4 s, 26/50 con 503 (n=3). **Corregido y re-medido** (n=3): p95 45–61 ms, 50/50 con 200, mediana de intentos 120 → 5 | Como mucho 16 peticiones esperan (`STORM_API_META_MAX_WAITERS`); el resto, 503 inmediato. Se prefiere a un cortacircuitos, que no actúa hasta que vence el primer plazo. Coste: bajo mucha carga, una elección larga rechaza algunas lecturas |

## 7. Decisiones que dependen de la medida (criterios fijados ya)

- **Pre-Vote:** se implementa si el hueco medio sin líder al reparar es > 1,2 s [criterio de B2].
- **Snapshots:** se implementan si un nodo reconectado tarda > 5 s en igualar `last_applied` [Decisión].
  Los latidos no entran en el log, así que no se espera.
- **Cortacircuitos en `MetaClient`:** se implementa si, sin quórum y con carga de `GET /jobs`, el p95 de la
  inferencia cacheada supera 1 s [Decisión] (normal: p50 22,8 ms [Medido B5]). Es una política de protección, no
  prueba de fallo (cap. 10 §22).

## 8. Instrumento (requisitos)

1. Partición con `f6_partition.sh`, también para 4 | 1 (H6-2). `f5_partition.sh` no se usa. El script mueve **solo la minoría**: la primera versión movía los cinco nodos uno a uno y perturbaba a la mayoría (control `C7`).
2. Peticiones a cada lado desde **dentro** de un nodo del lado, con `docker exec`.
3. Control positivo antes de medir: un nodo de la minoría **no** alcanza `meta` de la mayoría y **sí** el suyo.
4. Registro de réplicas leído justo antes de inyectar; cola drenada antes de cada escenario.
5. Duración de la partición: 45 s (mayor que `stale_max` = 30 s).
6. Hay dos clases de corte y se miden las dos. **Fallo rápido** (F6): el DNS responde error en ms [Medido].
   **Agujero negro** (`f4_loss.sh <nodo> 100`): el nodo no puede enviar nada y las conexiones deberían colgarse
   hasta el timeout [Suposición: comprobar con el control antes de medir].
7. [Medido] En F6 4 | 1 el puerto publicado del nodo aislado **sigue respondiendo desde el host**: un cliente puede
   quedar apuntando a la minoría (H6-4).
