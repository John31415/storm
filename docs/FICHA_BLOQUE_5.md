# STORM — Ficha de defensa del Bloque 5 (API de Python sobre el clúster real)

Todo lo que sigue se sostiene con tests (`uv run pytest`, 462), con la campaña del clúster real
(`docs/EXPERIMENTOS_BLOQUE_5.md`, datos en `experiments/fase2/api/`) o se declara como no probado.

## 1. Qué problema resuelve este bloque

Hasta el Bloque 4 la API de Python corría contra `FakeCluster` (memoria de un proceso). Ahora cada nodo
tiene un `api` **sin estado propio** que habla con `meta` (Raft) y `store` por HTTP, y sigue sirviendo el contrato
v1 con **dos fallos simultáneos**. La API pública v1 tiene una sola URL: **el failover entre `api` lo hace el cliente**
(el arnés usa `Failover`); lo que el servidor garantiza es que cualquier `api` vivo responde igual.

## 2. Invariantes y dónde viven

| # | Invariante | Dónde | Cómo se falsaría |
|---|---|---|---|
| A1 | Un reintento interno tras `no_quorum` no duplica un job | `MetaClient` (mismo `id`) + `create_job` idempotente en `meta` (B2) | `test_no_quorum_after_apply_retry_with_same_id_creates_one_job`; A1/A2/D* «exactamente una vez» = 0 violaciones |
| A2 | El `api` nunca carga bytes cuyo SHA-256 ≠ el registrado en `meta` | `ReplicaClient.get` (descarga a `.part`, verifica, `rename`) + `RemoteArtifactStore.fetch` | `test_get_skips_corrupt_replica…`, `test_artifact_with_wrong_registered_checksum_is_never_loaded`; mutación: sin verificación fallan 2 tests |
| A3 | Un `deploy` fallido no cambia el modelo activo | `DeploymentService.deploy`: cargar **antes** de `activate` | `test_deploy_with_all_replicas_down_keeps_the_previous_active`; **A3d** (503 en 48 ms, puntero intacto); mutación: invertir el orden falla 2 tests |
| A4 | Tras `deploy` en un `api`, ese mismo `api` infiere con la versión nueva | invalidación local de la vista | `test_deploy_is_visible_immediately_on_the_same_node…`; A6 P6.3 = 54,5 ms |
| A5 | Obsolescencia del puntero ≤ TTL entre nodos | `DeploymentService._current` | `test_other_node_sees_the_new_pointer_within_ttl`; **A6: máx 1004,1 ms con TTL 1000** |
| A6 | `queue_full` ⇒ no existe el job | `meta` (B3) + `RemoteJobRepository` → `ClusterRejected` | `test_queue_full_through_JobService…`; B3 P5 |
| A7 | Un dataset registrado tiene ≥ 3 réplicas | `meta` (I4 de B4) + subida RF=3 antes de registrar | `test_register_with_fewer_than_three_stores_registers_nothing`; D2/D3 Pd.7 |
| A8 | Estadísticas de N nodos = estadísticas de la unión de sus logs | `InferenceStatsService` + `_summary` compartida | propiedad con 20 semillas; A1/D3/D4 cabecera exacta |
| A9 | El orden de candidatos Python = Go | `ReplicaClient.order` | `testdata/order_vectors.json` (28 casos) leído por Go **y** Python: `TestOrderVectors` pasa |
| A10 | Con `meta` sin quórum, una petición con vista válida no espera a `meta` (salvo la primera que descubre el corte) | modo degradado de `DeploymentService` | 5 tests; **A7′: 773 inferencias en 25 s (antes 13), 503 en 5,6 ms (antes 5 s)** |
| A11 | El mismo `Idempotency-Key` produce el mismo job; otro cuerpo, 409 | `job_id = uuid5(ns, clave)` en `JobService` | `test_api_idempotency_key.py`; **A5 F8/F9: 8/8 con clave, 10 POST concurrentes → 1 job** |

## 3. Garantía que se defiende

**Cualquier `api` vivo sirve el contrato v1 aunque fallen dos componentes cualesquiera de `meta`, `store`, `worker` o `api`
(o dos nodos completos), mientras `meta` conserve quórum 3/5 y haya ≥ 3 `store` vivos para escribir.**
Una lectura es linealizable (ReadIndex) salvo la **inferencia**, cuya lectura del puntero «modelo activo» está acotada:
obsolescencia ≤ `TTL` (1 s) en operación normal y ≤ `stale_max` (30 s) sin quórum. Nunca se sirve un modelo que no haya sido activo.
Lo que **no** garantiza: reintento seguro de `POST /jobs` **sin** `Idempotency-Key` (at-least-once, probado: 4/4 duplican); `POST /datasets` repetido
tras respuesta perdida da 409; un tercer fallo; que el `api` caído conmute solo (lo hace el cliente).

## 4. Qué se predice ante cada fallo (con evidencia)

| Fallo | Predicción | Evidencia |
|---|---|---|
| Cae un proceso `api` | El cliente salta al siguiente nodo; 0 fallos visibles; el estado está en `meta` | A1: 0 fallos, intento fallido 7,5 ms p95, revive en 4,5 s |
| Cae el líder de `meta` bajo carga | 0 fallos; la latencia máxima ≈ una elección | A2: 639,6 ms; 0 operaciones > 5 s |
| 2 `meta` (líder + seguidor) | Quórum 3/5; mismo comportamiento | D1: 839,4 ms; ciclo completo OK |
| 2 `store` | Se sube a los 3 vivos; el registro vuelve a 3 réplicas | D2: dataset en {n1,n4,n5}; reparado en 11,2 s |
| 2 nodos completos (`docker kill`) | Cliente salta; dataset en los 3 vivos; cabecera `n4,n5` | D3: 192,6 ms; reparado en 11,6 s |
| `api` + líder de `meta` | Salta de nodo y espera la elección | D4: 650,8 ms; cabecera `n1` |
| Respuesta perdida tras un efecto exitoso | Con clave: 1 job. Sin clave: 2 jobs (declarado) | A5: 8/8 y 4/4 |
| 5 registros concurrentes del mismo nombre | 1×201, 4×409, 4 huérfanos | A5: 1/4/4 |
| `deploy` con 2 de las 3 réplicas caídas | OK desde la superviviente, verificada | A3: 200, predicción idéntica, SHA correcto |
| `deploy` con las 3 réplicas registradas caídas | 503 `model_artifact_unavailable`, activo intacto | A3d: 48 ms |
| `meta` sin quórum (fuera de nivel 2) | Inferencia sirve la vista vieja ≤ 30 s, luego 503 inmediato; lecturas sin caché: 503 a los 5 s | A7′ y A7 |
| Primera inferencia/`deploy` en un `api` recién arrancado | Cuesta el arranque en frío salvo que la precarga haya terminado | A3: 6449 ms sin precarga, 78,5 ms con ella. **Ventana tras arrancar: no medida** |
| Partición de red (F5/F6) | **No probado (Bloque 6).** Predicción: CP; el `api` de la minoría responde `cluster_unavailable`/vista vieja; el de la mayoría sirve | — |

## 5. Justificación de los parámetros

- **`meta_timeout_ms`=1000 (por intento):** igual al RPC de `HTTPMeta` en Go; un intento a un `meta` colgado no puede consumir el plazo entero.
- **`meta_deadline_ms`=5000:** supera el peor hueco sin líder medido en B3 (≈ 4,2 s) y ninguna operación de A2/D1/D4 lo alcanzó (máx 839 ms). **Coste:** con `meta` sin quórum una lectura sin caché espera 5 s y da 503 (medido).
- **`active_ttl_ms`=1000:** cota de obsolescencia entre nodos (medida: ≤ 1004 ms) a cambio de ≤ 1 lectura por segundo y modelo. `0` = linealizable (medido: 68,7 ms de ventana).
- **`active_stale_max_ms`=30000:** supera la elección más larga observada (≈ 4,2 s) con margen amplio y limita cuánto se sirve un puntero que no se ha podido confirmar.
- **`rf`=3, `store_deadline_ms`=30000:** heredados de B4. **Plazo por socket** (no total) en Python: límite declarado.
- **Precarga de ML:** medida primero (6,4–7,7 s en 5 ocasiones), arreglo después (78,5 ms).

## 6. Puntos únicos de fallo

Ninguno en el servidor para lectura de contrato. **El cliente es el SPOF de la API v1** (una URL): se declara en el informe.
Para escribir hace falta quórum de `meta` y ≥ 3 `store` vivos (B4). El pre-chequeo de nombre exige `meta` disponible: con `meta` sin líder el registro falla **antes** de subir nada (no deja huérfanos).

## 7. Preguntas de defensa previsibles

- **¿Por qué el failover está en el cliente y no en un balanceador?** El contrato v1 expone una URL y prohibimos infraestructura que oculte una operación distribuida. El arnés implementa el cliente con lista de endpoints y lo prueba con control positivo.
- **¿Por qué reintenta el `api` tras `no_quorum` si el agente Go no?** La petición HTTP es síncrona: el agente tiene su propio bucle. Es seguro porque todas las escrituras tienen clave natural; `outcome_unknown` se informa en el 503.
- **¿Qué es `outcome_unknown`?** Un 503 `submission_failed` con «resultado desconocido» **puede haberse aplicado**: `GET /jobs/{job_id}` lo resuelve (A2 P2.4: 0 perdidos, 0 fantasmas).
- **¿Cómo se evita servir un modelo equivocado?** El contenido es inmutable y verificado por hash; solo el puntero puede estar obsoleto y eso está acotado y declarado.
- **¿Por qué el TTL no es 0?** El coste de ReadIndex es 7,4 ms, no un latido; el TTL no compra latencia (inferencia p50 22,8 ms) sino **disponibilidad** (A7′) y menos carga en el líder.
- **Modificar en vivo:** `STORM_API_ACTIVE_TTL_MS=0 bash scripts/cluster_fresh.sh` y repetir `a6 --ttl-ms 0`; `STORM_API_PRELOAD_ML=0` reproduce el arranque en frío.
- **Una sugerencia de IA rechazada/corregida:** mi primer diseño dejaba cada inferencia esperar el plazo de 5 s sin `meta`; lo vi por aritmética (13 = 8 + 5) antes de ver la distribución y se corrigió. Mi propuesta de borrar `training_tasks` ocultaba que **tres algoritmos solo tenían test por ahí**: se portaron al runner antes de borrar.

## 8. Qué NO se ha probado (para no sobreafirmar)

Partición de red; tres fallos (salvo A3d y A7 como comprobaciones de seguridad); nodo congelado (F3) y pérdida de paquetes (F4); sobrecarga de la API (F16); la ventana de arranque
en frío justo tras arrancar un `api`; limpieza de huérfanos de dataset (10 min); cientos de jobs; `meta` con snapshot; un cliente que no use `Idempotency-Key`; el origen de Pd.5 y la lentitud de Pd.6.
Un solo host y n = 5.
