# STORM — Registro experimental del Bloque 3 (workers, leases, scheduling)

**Estado:** cerrado el 19 dic 2026. Las predicciones P1–P8 son las de `docs/WORKERS.md` §10, escritas el 15 dic **antes de cualquier código**, y no se han modificado. La predicción «0 runners huérfanos» se añadió el 18 dic al descubrir el defecto del runner (ver §3) y se marca aparte.

**Arnés:** `scripts/experiments/worker_experiments.py` (stdlib), lanzado por `scripts/run_campaign_b3.sh` con un clúster limpio por escenario (`scripts/cluster_fresh.sh`). Evidencia cruda en `experiments/fase2/workers/<escenario>-<UTC>.json` y `run-<UTC>.log`. Imagen `storm:native` reconstruida con el runner corregido. Un solo host, 5 contenedores (2 CPU y 2,5 GB cada uno).

## 0. Instrumento y sus sesgos

- **Instante del kill:** tomado *dentro* del contenedor, en el mismo `sh -c` que el `kill -9` (lección del Bloque 2). Para F3 (`docker pause`) se toma en el host justo antes y después de la orden; es una cota.
- **Sondeo del job:** cada 100 ms contra los `meta` publicados. Sirve para cifras de segundos, no por debajo de ~0,2 s.
- **Dos defectos del arnés en la primera serie (corregidos y repetidos P1 y P3):**
  1. *Huérfanos.* El patrón `grep storm.worker.run` coincidía con el propio `sh -c` y con el `grep`: siempre 2 falsos positivos. La primera serie de P1 (`p1-20261219T021933Z.json`) **no es evidencia** sobre huérfanos.
  2. *Sondeo de un nodo congelado.* El job cae siempre en `n1` (desempate por `node_id`) y el sondeo preguntaba primero a `n1`; con `docker pause` la petición se cuelga hasta el timeout de 4 s. La primera serie de P3 dio 8,12 s por esa causa.
- **No cubierto por el instrumento:** `expire_worker` no se lee del log de `meta`; P8 lo infiere.

## 1. Resultados

| # | Predicción (WORKERS.md §10) | Observado | Veredicto |
|---|---|---|---|
| P1 | F1 sobre worker con `mlp`: kill→`attempt 2` mediana 6,8 s, rango 6,0–7,6; 1 modelo | Serie 1 (n=5): mediana 6,73 s (6,34–6,86). **Serie corregida** (n=5): 6,27 s (6,26–6,38). `SUCCEEDED attempt=2`, 1 modelo en 10/10 | **Cumple**; mediana 0,5 s por debajo (predicción pesimista) |
| P1b | kill→`started` del attempt 2 | `started_at` conserva el primer inicio (ciclo v1) | **No evaluable** |
| P1c (18 dic, añadida) | 0 runners huérfanos a +3 s | Serie corregida: [0,0,0,0,0] | **Cumple.** Control positivo (19 dic): con un `mlp` en curso el contador da 1 en el nodo que lo ejecuta y 0 en los demás |
| P2 | F2: incarnation +1; `register`→`assign` ≤ 0,6 s | n=3: (1→2), (2→3), (3→4); mediana 0,12 s (0,11–0,15); `attempt=2`, 1 modelo | **Cumple** |
| P3 | F3 > 7 s: otro worker; el zombi mata su runner ≤ 1 s; 0 duplicados | **Serie corregida** (n=3): pausa→`attempt 2` mediana 6,92 s (6,80–7,81); `runner_killed` a +57/+63/+66 ms; re-registro a +0,17/+0,70/+0,82 s; 1 modelo | **Cumple**, con otro mecanismo (§2) |
| P4 | 8 `tfidf_logreg`: reparto {2,2,2,1,1}; lote 58–75 s | {n1:1, n2:2, n3:2, n4:2, n5:1}; 73,8 s; 8 `SUCCEEDED` | **Cumple**, cerca del tope. «Los 5 primeros en 5 workers distintos» **no evaluada** (el arnés solo guarda el primer worker visto por job) |
| P5 | 30 jobs en < 1 s: se aceptan 16–22 | 16 aceptados, 14 `queue_full`; ráfaga 0,37 s; los 16 `SUCCEEDED` | **Cumple en el límite inferior** |
| P6 | 0 elecciones espontáneas durante F16 | 0 | **Cumple** |
| P7 | líder `meta` + worker con el job, a la vez: `attempt 2` a los 7,5–9 s | n=3: mediana 7,85 s (7,81–8,02); kills separados 3, 7 y 34 ms; `attempt=2`, 1 modelo | **Cumple** |
| P8 | elección con workers sanos: 0 `expire_worker`; ningún job pierde su attempt | n=3: 5 workers `ALIVE` a los 15 s, `attempt=1`, 1 modelo | **Cumple** (evidencia indirecta) |

## 2. Hallazgos

- **El zombi congelado se autoneutraliza antes de recibir un 409.** P3 preveía «recibe 409 en su siguiente latido». Se observa `self_lease_expired` junto a `runner_killed`: al descongelar, el reloj ya ha pasado `worker_self_ms` y el chequeo de autoexpiración corre antes del latido. Es consecuencia de `worker_self_ms (5 s) < lease_ms (7 s)`: un congelado no puede llegar a un 409 porque se mata antes. El camino 409 solo se ejerce en tests unitarios (`TestZombieAgentReRegistersOn409`).
- **Reparto con poca carga.** Con un job aislado el scheduler lo asigna siempre a `n1` (menos carga, empate por `node_id`). Ray concentraba en un worker por su política de empaquetado (H6); STORM concentra de forma determinista y explicable. Con saturación reparte {2,2,2,1,1}.
- **Safety:** en los 20 jobs con fallo (P1, P2, P3, P7, P8) hubo exactamente 1 modelo por job, sin pérdidas ni duplicados.
- **Datos viejos contaminaron el primer humo:** los volúmenes del Bloque 2 conservaban 50 281 jobs `PENDING` (sin workers nunca se ejecutaron). `queue_full` apareció con un detalle legible. El estado de `meta` crece sin compactar (snapshots recortados, Bloque 2).

## 3. Defecto del runner (hallado al leer P1)

`ExecRunner` ponía al runner en su propio grupo (`Setpgid`) para matarlo con `SIGKILL` al grupo; pero entonces `kill -9` del proceso `worker` **no** arrastraba al runner (P1 lo suponía). Corregido con `Pdeathsig=SIGKILL` y `runtime.LockOSThread` (el aviso del kernel va ligado al hilo que hizo `fork`). Test: `TestRunnerDiesWhenAgentIsKilled`; sin `Pdeathsig` falla. **Límite:** solo alcanza al hijo directo; un nieto (p. ej. `multiprocessing`) podría sobrevivir. El runner actual no los crea. Solo Linux.

## 4. Lo que estos experimentos NO cubren

- Un solo host; n = 3 a 5: ningún percentil es fiable y no se comparan escenarios entre sí.
- `retire_ms` (300 s) y `max_attempts` agotados: probados solo en tests unitarios, no en el clúster.
- Un tercer fallo, `store` (aún no existe), pérdida y retraso de red (F3 delay, F4) sobre workers.
- F3 congela el **nodo entero**, incluida su réplica de `meta`: no es un fallo de proceso y no se compara con P1.
- El coste por tick del scheduler con decenas de miles de jobs no se midió.
- Artefacto y dataset en disco local del nodo (provisional): un nodo perdido pierde sus artefactos hasta el Bloque 4.
