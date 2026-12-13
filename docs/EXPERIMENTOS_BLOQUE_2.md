# STORM — Registro experimental del Bloque 2 (`meta`: Raft propio)

**Estado:** predicciones escritas el 13 dic 2026, **antes** de ejecutar ningún experimento en el clúster Docker. Las secciones «Resultado», «Conclusión» y «Evidencia» se rellenan después con la salida del arnés. Las predicciones salen de `docs/RAFT.md` §6 y §10, con la `fsync` medida (mediana 6,0 ms, p95 6,3 ms en el disco del host).

**Arnés:** `scripts/experiments/meta_experiments.py` (stdlib, solo lee y escribe a través de la API de `meta` y de `scripts/faults/*`). Evidencia cruda en `experiments/fase2/meta/<escenario>-<UTC>.json`.

## 0. Preparación

```bash
python3 scripts/patch_compose_meta.py       # publica meta (9001-9005) y los temporizadores
docker compose config -q && bash scripts/build_image.sh && bash scripts/cluster_up.sh
python3 scripts/experiments/meta_experiments.py form
```

**Cómo se mide.** Un único cliente escribe jobs de uno en uno (`POST /v1/jobs`), reintentando el **mismo id** hasta recibir 201/200, como hará el cliente del Bloque 5. De ahí salen: el **apagón de escrituras** (desde el disparo hasta la primera escritura confirmada) y el **mayor hueco entre confirmaciones**. El **instante del nuevo líder** sale de los logs (`became_leader`, campo `ts`). Los **mandatos consumidos** y las **elecciones iniciadas** salen de `/v1/status` y de los eventos `became_candidate`. La comprobación **exactamente-una-vez** compara, al final, todo lo confirmado con lo que hay en el estado (una lectura linealizable): nada confirmado puede faltar ni repetirse, y nada sin confirmar puede aparecer salvo el id que estaba en vuelo. El instante del disparo es la línea `TRIGGER` del script de fallo; si no se encuentra, el arnés avisa y usa el fin del script (sobreestima unos cientos de ms).

**Autocomprobación del arnés (NO es evidencia del clúster).** Se ejecutó contra 5 procesos reales del binario `meta` en una máquina de 1 CPU, sin Docker ni `fsync` real: F1 sobre el líder, 3 pruebas: nuevo líder mediana 0,75 s (0,69–0,83), apagón mediana 0,77 s, 1 elección salvo en una prueba (2), exactamente-una-vez OK con 229–387 escrituras por prueba. Dos fallos de procesos, 3 pruebas: nuevo líder mediana 0,74 s (0,68–0,95), elecciones medianas 2. Sirven para ver que el arnés mide y que no hay perdidas ni duplicados, no para validar las predicciones.

---

## M0 — Formación del grupo

| | |
|---|---|
| **Escenario** | F0, clúster recién levantado con `cluster_up.sh` |
| **Workload** | Ninguno; después un dataset y una lectura |
| **Afirmación bajo prueba** | Las 5 réplicas `meta` forman un grupo con **exactamente un líder** y 4 seguidores que lo reconocen en el mismo mandato; una escritura en el líder se lee de vuelta de forma linealizable |
| **Predicción** | Un líder en ≤ 3 s tras `cluster_up.sh`; mandato 1 ó 2; roles 1 leader + 4 follower; escritura + lectura OK |
| **Configuración** | Valores por defecto: latido 100 ms, elección 500–1000 ms, RPC 300 ms |
| **Trigger** | `cluster_up.sh` |
| **Comando** | `python3 scripts/experiments/meta_experiments.py form` |
| **Resultado / Conclusión** | *pendiente* |
| **Incertidumbre** | Una sola formación; el tiempo de arranque de los 5 contenedores no se controla |

## M1 — F1: caída del proceso `meta` del líder

| | |
|---|---|
| **Escenario** | F1 sobre el líder (solo su proceso `meta`; sus otros 3 procesos siguen vivos) |
| **Workload** | Un cliente escribiendo jobs continuamente (~70–80 escrituras/s) |
| **Afirmación bajo prueba** | Tras caer el líder, se elige otro y el servicio se reanuda sin perder ni duplicar nada confirmado; la réplica caída se pone al día al volver |
| **Predicción** | **Nuevo líder (logs):** mediana 0,58–0,72 s, p95 < 1,1 s, máx < 2,2 s. **Apagón de escrituras:** ≈ nuevo líder + 0,03–0,06 s. **Elecciones iniciadas:** 1 en ≥ 90 % de las pruebas (el resto, un voto dividido, que añade ~0,75 s). **Mandatos consumidos:** 1 en ≥ 90 %. **Exactamente-una-vez:** OK en todas; a lo sumo 1 escritura por prueba con resultado desconocido. **Puesta al día:** < 2 s |
| **Razón** | Mínimo de 4 temporizadores uniformes en [500,1000) ms = 600 ms, menos ≈ 50 ms desde el último latido, más ≈ 4 `fsync` encadenados (≈ 25 ms) y la ronda de votos |
| **Configuración** | Valores por defecto |
| **Trigger** | `scripts/faults/f1_kill.sh <líder>:meta` (la línea `TRIGGER` da el instante) |
| **Comando** | `python3 scripts/experiments/meta_experiments.py f1-leader --trials 8` |
| **Resultado / Conclusión** | *pendiente* |
| **Qué la falsaría** | Mediana > 1,0 s (los temporizadores sobran), > 1 elección en > 25 % (el rango de aleatorización es corto), o cualquier pérdida/duplicado |
| **Incertidumbre** | 8 pruebas no dan un p95 fiable; un solo fallo por prueba |

## M2 — Dos fallos simultáneos (el requisito de nivel 2 sobre `meta`)

| | |
|---|---|
| **Escenario** | Caen a la vez el líder y un seguidor: **(a) procesos** `meta` de ambos, **(b) nodos** completos, **(c) mixto** (nodo del líder + proceso `meta` de otro) |
| **Workload** | Igual que M1 |
| **Afirmación bajo prueba** | Con 3 de 5 réplicas vivas hay mayoría: el servicio se reanuda, no se pierde ni duplica nada, y las réplicas caídas se ponen al día. (Y que, hoy, matar un nodo completo o solo su `meta` es indistinguible para `meta`.) |
| **Predicción** | **Nuevo líder:** mediana 0,62–0,85 s, p95 < 1,8 s, máx < 3,0 s. **Elecciones:** 1 en ≈ 85 % (con 3 vivos, la elección necesita **los 3 votos**: si dos réplicas vencen casi a la vez, nadie gana y se repite, probabilidad ≈ 14 % con δ ≈ 25 ms). **Exactamente-una-vez:** OK. **Variantes (a), (b) y (c) sin diferencia apreciable** en `meta` |
| **Trigger** | Dos scripts `f1_kill.sh` lanzados en paralelo; el arnés informa la separación entre disparos |
| **Comando** | `... two-failures --variant procesos\|nodos\|mixto --trials 5` |
| **Resultado / Conclusión** | *pendiente* |
| **Qué la falsaría** | Una diferencia clara entre (a) y (b) revelaría un acoplamiento oculto entre procesos del nodo; una sola pérdida o duplicado, un fallo de safety |
| **Límite honesto** | No se prueba un tercer fallo: con 2 vivas no hay mayoría (RAFT.md §10, `TestHTTPClusterWithoutQuorum...`) |

## M3 — F5: seguidor aislado y reparación (la decisión O1, sin Pre-Vote)

| | |
|---|---|
| **Escenario** | F5 sobre un seguidor durante `--isolate-s` (6 s), luego `f7_heal.sh` |
| **Afirmación bajo prueba** | (i) La mayoría sigue escribiendo sin interrupción mientras el seguidor está aislado. (ii) **Sin Pre-Vote**, al reconectar, el mandato inflado del aislado **depone al líder estable** y hay una elección extra (RAFT.md §10) |
| **Predicción** | (i) mayor hueco entre confirmaciones al aislar < 0,3 s; **el aislado se ve como `candidate` y su mandato sube ≈ 1 cada 0,75 s** (≈ 6–10 mandatos en 6 s). (ii) tras reparar: **el líder cambia en ≥ 80 % de las pruebas**, mandato final > mandato máximo visto en el aislado, y **mayor hueco al reparar 0,6–1,2 s**; el aislado se pone al día en < 2 s. Exactamente-una-vez: OK |
| **Qué la falsaría** | Si el líder **no** cambia casi nunca y el hueco es < 0,3 s, mi análisis de la disrupción es incorrecto. Si cambia siempre y el hueco medio > 1,2 s, pesa a favor de implementar Pre-Vote (O1) |
| **Comando** | `... f5-follower --trials 5 --isolate-s 6` |
| **Resultado / Conclusión** | *pendiente* |
| **Incertidumbre** | La vista «desde dentro» del aislado se obtiene con `docker compose exec` (≈ 10 muestras/s) |

## M4 — F5: líder aislado

| | |
|---|---|
| **Escenario** | F5 sobre el líder, 6 s, luego `f7_heal.sh` |
| **Afirmación bajo prueba** | El líder aislado **no confirma ni sirve lecturas** y abdica por CheckQuorum; la mayoría elige otro y escribe; al reparar, el antiguo líder converge sin perder nada confirmado |
| **Predicción** | **El aislado deja de ser líder:** mediana ≈ 0,75 s, máx ≤ 1,05 s (RAFT.md §8, cota 2 × `ElectionMin`). **Apagón de escrituras:** 0,7–1,3 s (la elección de la mayoría más, a lo sumo, un intento del cliente al líder aislado que agota su timeout de 0,6 s). Tras abdicar, el antiguo líder **se comporta como un seguidor aislado** (sube su mandato), así que al reparar **también hay disrupción** (hueco al reparar 0,6–1,2 s). Exactamente-una-vez: OK; ninguna escritura enviada al aislado se confirma |
| **Comando** | `... f5-leader --trials 5 --isolate-s 6` |
| **Resultado / Conclusión** | *pendiente* |

## M5 — F6: partición simétrica `[n1,n2] | [n3,n4,n5]`

**Pendiente.** Necesito ver `scripts/faults/f6_partition.sh` (y `lib.sh`) para invocarlo desde el arnés sin adivinar sus argumentos. Predicción provisional: la mitad con 3 réplicas sigue escribiendo; la de 2 solo da `not_leader` / `no_quorum`; al reparar, convergen sin pérdida (con la misma disrupción que M3 si la minoría subió su mandato).

---

## Lo que estos experimentos NO cubren

Caída del nodo con `meta` líder **y** una copia pendiente de commit en `store` (Bloque 4); `fsync` real en el volumen Docker bajo carga de entrenamiento (la contención de CPU con el `mlp` se prueba en el Bloque 3); F3/F4 (retraso y pérdida) y F16 (sobrecarga) sobre `meta`; un tercer fallo. Todo corre en **una sola máquina**: los contenedores no son dominios de fallo físicos independientes.