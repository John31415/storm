# STORM — Ficha de defensa global

## 1. En una frase

Cinco nodos con `meta` (Raft, 5 réplicas), `store` (RF = 3), `worker` y `api`. Con dos fallos cualesquiera quedan 3 de cada uno: quórum para decidir y sitio justo para tres copias.

## 2. Invariantes y dónde viven

| Invariante | Dónde | Cómo se rompería |
|---|---|---|
| Un líder por mandato | Voto persistido antes de responder (`internal/raft/node.go`, `wal.go`) | No persistir `votedFor` |
| Confirmado = en ≥ 3 réplicas | Commit por mayoría, solo entradas del mandato actual | Contar antes del `fsync` |
| Lectura linealizable | `Node.Read` (ReadIndex) | Servir sin ronda de latidos posterior |
| `SUCCEEDED` ⇔ existe el modelo | Comando `commit` (`internal/meta/state.go`) | Crear el modelo en otro comando |
| Un modelo por job | Fencing `(attempt, incarnation)` | Aceptar un `attempt` viejo |
| Sin modelo con < 3 réplicas | Validación de `commit` | Aceptar 2 |
| Un blob visible está completo | `link(2)` tras `fsync` (`internal/store/store.go`) | `rename` que sobrescribe |
| No se borra lo registrado | `PlanOrphans` (`internal/meta/repair.go`) | Borrar el `attempt` vigente |
| El runner aislado muere antes de reasignar | `armLeaseLocked`: 5 s < 7 s (`internal/worker/agent.go`) | Lease del líder menor que el del agente |
| No se cargan bytes no registrados | `replica_client.py` | Publicar en caché sin comparar el hash |
| Un `deploy` fallido no cambia el activo | `deployment_service.py` | Activar antes de cargar |

## 3. Predicción ante cada fallo

| Fallo | Qué pasa |
|---|---|
| Líder de `meta` | Elección en ≈ 0,65 s; las escrituras se reintentan con el mismo id |
| 2 `meta` | 3 de 5, se sigue |
| 3 `meta` (fuera de garantía) | `503`; inferencia con vista ≤ 30 s |
| Worker | Lease de 7 s, `attempt+1`, un modelo |
| Solo el runner, por una señal | Sin `fail`; vence el lease y `attempt 2` en ≈ 6–7 s |
| Runner que sale con error | `FAILED runner_crashed`, sin reintento |
| 2 `store` | Se lee de la tercera copia; reparación en 6,5–8,5 s |
| `api` | El cliente conmuta; faltan sus estadísticas |
| Nodo congelado | El agente se autoexpira y se re-registra |
| Nodo con 300 ms de retraso o 20 % de pérdida | Elecciones repetidas (11 a 14 en menos de 1 min); el cliente no ve fallos y los jobs terminan |
| Partición | La mayoría opera; la minoría `503` |
| Tras reparar | Convergencia ≈ 1 s; puede haber una elección extra |

## 4. Preguntas difíciles

- **¿Por qué CP?** Aceptar escrituras en la minoría obligaría a reconciliar jobs y modelos divergentes.
- **¿Por qué RF = 3 y no quórum de escritura 2?** Las dos copias podrían estar en los dos nodos que caen.
- **¿Por qué los latidos no van por Raft?** Serían 5 `fsync` por segundo en un log sin compactar. El líder nuevo concede una gracia.
- **¿Qué significa un timeout?** Sospecha. Una sospecha falsa repite trabajo; el fencing impide la corrupción.
- **¿Es `POST /jobs` exactamente una vez?** Solo con `Idempotency-Key`. Sin ella, *at-least-once*.
- **¿Qué significa `503 no_quorum` en una escritura?** Resultado desconocido: pudo aplicarse.
- **¿Puede el `api` servir un modelo viejo?** Sí: hasta 1 s con `meta` sano y 30 s sin él. Nunca uno que no haya sido activo.
- **¿Dónde está el punto único de fallo?** En el cliente, si solo conoce un `api`. Y en el host: todo corre en una máquina.
- **¿Por qué no Pre-Vote ni snapshots?** Se fijó un criterio antes de medir (hueco > 1,2 s; convergencia > 5 s) y no se cumplió. Pero `f3` y `f4` mostraron después que un solo nodo lento provoca elecciones continuas: hoy Pre-Vote es la primera mejora que haría.
- **¿Qué es más lento que con Ray?** Detectar un fallo de tarea: 0,16 s frente a unos 6 a 7 s.

## 5. Puntos débiles (decirlos antes de que los encuentren)

Un runner que sale con error no se reintenta; un nodo lento provoca elecciones repetidas; `dataset_unavailable` terminal con una sola réplica viva; redundancia de `meta` que no vuelve sola; sin verificación periódica de blobs; estadísticas no replicadas; un job `FAILED` sin explicar en una serie defectuosa.

## 6. Operar en vivo

```bash
set -a; source .env; set +a
for i in 1 2 3 4 5; do curl -s -H "Authorization: Bearer $STORM_TOKEN_CLIENT" localhost:900$i/v1/status; echo; done   # líder
docker kill storm-n2-1 storm-n4-1      # dos nodos
docker start storm-n2-1 storm-n4-1
for i in 1 2 3 4 5; do docker logs storm-n$i-1 2>&1 | grep job_assigned; done
```

Parámetros que se cambian exportándolos antes de `cluster_fresh.sh`: `STORM_META_LEASE_MS`, `STORM_WORKER_SELF_LEASE_MS`, `STORM_META_MAX_QUEUE`, `STORM_API_ACTIVE_TTL_MS` (0 = lectura linealizable), `STORM_API_META_MAX_WAITERS`, `STORM_API_PRELOAD_ML`.

**Practicar:** predecir qué pasa con `STORM_META_LEASE_MS=4000` (menor que los 5 s del agente: dos runners del mismo job pueden coincidir, y el fencing sigue impidiendo dos modelos).
