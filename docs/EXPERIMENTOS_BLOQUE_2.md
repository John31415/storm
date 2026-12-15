# STORM — Registro experimental del Bloque 2 (`meta`: Raft propio)

**Estado:** cerrado el 15 dic 2026. Las predicciones se escribieron el 13 dic, **antes** de ejecutar nada en el clúster Docker, y no se han modificado. Salen de `docs/RAFT.md` §6 y §10, con `fsync` medido en el volumen de un nodo: mediana 6,03 ms, p95 6,32 ms, máx 14,22 ms (umbral de rediseño de RAFT.md: 30 ms).

**Arnés:** `scripts/experiments/meta_experiments.py` (stdlib). Evidencia cruda en `experiments/fase2/meta/<escenario>-<UTC>.json`. Clúster: 5 contenedores levantados con `docker run` (`scripts/cluster_up.sh`; `docker compose` está prohibido por el profesor).

## 0. Cómo se mide, y dos series

Un cliente escribe jobs de uno en uno (`POST /v1/jobs`) y reintenta el **mismo id** hasta recibir 200/201. De ahí sale el **mayor hueco entre confirmaciones**. El instante del nuevo líder sale de los logs (`became_leader`). La comprobación **exactamente-una-vez** compara todo lo confirmado con una lectura linealizable final: nada confirmado falta ni se repite, y nada sin confirmar aparece salvo el id en vuelo.

**Hubo dos series, y se conservan las dos.**

| Serie | Qué es | Defecto |
|---|---|---|
| **Original** (13–14 dic) | Primera campaña completa | (1) El `TRIGGER` se imprimía **antes** de `docker exec ... kill -9`; `docker exec` tarda 0,25–0,29 s (medido, 5 repeticiones), así que todas las latencias de elección salen sesgadas hacia arriba. (2) En F5 el estado del aislado se muestreaba con un `docker exec` por muestra (≈ 3 por segundo) y el trigger era previo al `disconnect`. (3) Corrió con el WAL acumulado de pruebas anteriores (mandatos hasta 315) |
| **Corregida** (15 dic) | Repetición con el instante del kill tomado **dentro** del contenedor (`date +%s%3N` en el mismo `sh -c` que el `kill -9`), trigger de F5 tras volver `docker network disconnect`, muestreo continuo cada 50 ms con un único `docker exec`, y clúster con volúmenes borrados (mandato inicial 2–3) | Ver «Límites» |

Las predicciones **no se ajustaron** a la serie corregida.

**Métrica descartada.** `apagon_escrituras_s` se mide desde el trigger hasta el primer ack posterior; como siguen llegando acks hasta el kill real, sale entre 0,000 y 1,49 s sin relación con el apagón. **No se cita.** La medida válida es `mayor_hueco_entre_acks_s`.

**Autocomprobación del arnés** (no es evidencia del clúster): 5 procesos reales del binario `meta` en una máquina de 1 CPU, sin Docker ni `fsync` real. Solo sirvió para comprobar que el arnés mide y que no hay pérdidas ni duplicados.

---

## M0 — Formación del grupo

| | |
|---|---|
| **Escenario / workload** | F0, clúster recién levantado; después una escritura y una lectura |
| **Afirmación** | Las 5 réplicas forman un grupo con exactamente un líder y 4 seguidores en el mismo mandato; la escritura se lee de vuelta de forma linealizable |
| **Predicción** | Un líder en ≤ 3 s; mandato 1 ó 2; 1 leader + 4 follower; escritura y lectura OK |
| **Resultado** | Con volúmenes limpios: líder estable en mandato 2 y 3 en las dos formaciones registradas (5 roles: 1 leader + 4 follower); escritura + lectura linealizable OK. Mandato 3 en una de ellas está **fuera** de «1 ó 2» (predicción fallada por 1 mandato; una elección extra al arrancar) |
| **Incertidumbre** | Dos formaciones; el arranque de los contenedores no se controla |

## M1 — F1: caída del proceso `meta` del líder

| | |
|---|---|
| **Escenario / workload** | F1 sobre el proceso `meta` del líder; un cliente escribiendo continuamente (~200–250 jobs confirmados por prueba) |
| **Afirmación** | Tras caer el líder se elige otro y el servicio se reanuda sin perder ni duplicar lo confirmado; la réplica caída se pone al día al volver |
| **Predicción** | Nuevo líder: mediana 0,58–0,72 s, p95 < 1,1 s, máx < 2,2 s. Una sola elección en ≥ 90 % de las pruebas. Exactamente-una-vez OK |
| **Razón** | Mínimo de 4 temporizadores uniformes en [500, 1000) ms ≈ 580 ms desde el último latido, más ≈ 50 ms de antigüedad del último latido y la ronda de votos (≈ 30–40 ms medidos) |

| Serie | n | Nuevo líder (logs) | Una sola elección | Exactamente-una-vez |
|---|---|---|---|---|
| Original (sesgada) | 8 | mediana 0,981 s, p95 = máx = 1,740 s | 5/8 | OK 8/8 |
| Corregida, tanda 1 | 8 | mediana 0,657 s, mín 0,536, p95 = máx = 1,450 s | 6/8 | OK 8/8 |
| Corregida, tanda 2 (con eventos de voto) | 12 | mediana 0,643 s, mín 0,552, p95 = máx = 0,867 s | **11/12** | OK 12/12 |

**Veredicto (serie corregida):** mediana **cumple** (0,643 y 0,657 en banda); máx **cumple**; p95 cumple en la tanda 2 y falla en la tanda 1 (1,450 s, causada por una prueba con 5 elecciones); «una sola elección ≥ 90 %» cumple solo en la tanda 2 (11/12 = 92 %) y falla en la 1 (75 %). Con n = 8 y 12 el intervalo es amplio: no se presenta como garantía. La serie original falla la mediana por el sesgo del instrumento (+ ≈ 0,26 s de `docker exec`).

**Causa de las elecciones dobles (tanda 2, eventos `vote_denied`):** 11 rechazos en 12 pruebas, **7 `already_voted`** (voto dividido: dos candidatos casi a la vez) y **4 `log_behind`** (candidato con el log atrasado, que no puede ganar). Ningún `stale_term`. Un caso capturado (mandatos 29→30): n2 se postula, n5 se postula 24 ms después, antes de que n2 reúna mayoría; n5 gana a los 49 ms desde la primera postulación. El código descarta temporizadores obsoletos con una generación comprobada dentro del cerrojo (`onElection`), y `handleVote` hace `persist()` antes de `resetElection()` y de enviar el voto: no hay defecto de temporizador. La siembra del azar es independiente por nodo (`crypto/rand`).

**Qué la falsaría:** mediana > 1,0 s; > 25 % de pruebas con más de una elección; cualquier pérdida o duplicado. Ninguna se dio en la serie corregida.

## M2 — Dos fallos simultáneos (requisito de nivel 2 sobre `meta`)

| | |
|---|---|
| **Escenario** | Caen a la vez el líder y un seguidor: (a) procesos `meta`, (b) nodos completos (`docker kill`), (c) mixto (nodo del líder + proceso `meta` de otro). Separación entre disparos medida: 0,007–0,263 s |
| **Afirmación** | Con 3 de 5 réplicas hay mayoría: el servicio se reanuda sin perder ni duplicar nada |
| **Predicción** | Nuevo líder: mediana 0,62–0,85 s, p95 < 1,8 s, máx < 3,0 s. Una sola elección ≈ 85 % (con 3 vivos la elección necesita los 3 votos). Exactamente-una-vez OK |

| Serie | Variante | n | Nuevo líder (mediana / p95) | Una sola elección | Exactamente-una-vez |
|---|---|---|---|---|---|
| Original | procesos | 5 | 0,975 / 1,312 s | 5/5 | OK |
| Original | nodos | 5 | 1,085 / 2,006 s | 3/5 | OK |
| Original | mixto | 5 | 0,923 / 1,902 s | 2/5 | OK |
| Corregida | procesos | 5 | **0,605** / 0,927 s | 5/5 | OK |
| Corregida | nodos | 5 | **0,811** / 1,755 s | 4/5 (una con 4 elecciones) | OK |
| Corregida | mixto | 5 | **0,856** / 1,090 s | 4/5 | OK |

**Veredicto (corregida):** nodos cumple mediana, p95 y máx. Mixto: mediana 0,856 s, 6 ms fuera de la banda. Procesos: mediana 0,605 s, 15 ms **por debajo** de la banda (predicción pesimista). Una sola elección: 13/15 = 87 % (cumple ≈ 85 %). Exactamente-una-vez **OK en las 30 pruebas de las dos series**, es decir, no hay pérdida ni duplicado con dos fallos simultáneos. En nodos, p95 = 1,755 s cumple «< 1,8 s» por 0,045 s y lo determina una sola prueba. **Con n = 5 por variante no hay potencia para distinguir variantes entre sí; no se afirma diferencia ni equivalencia.**

**Límite honesto:** no se prueba un tercer fallo (con 2 vivas no hay mayoría; `TestHTTPClusterWithoutQuorumRejectsWritesAndRecovers`). En las variantes con `docker kill` el trigger es previo al comando: es una cota superior de decenas de ms.

## M3 — F5: seguidor aislado y reparación (O1: ¿Pre-Vote?)

| | |
|---|---|
| **Escenario** | F5 sobre un seguidor durante 6–7 s, luego `f7_heal.sh` |
| **Predicción** | (i) la mayoría sigue escribiendo; el aislado figura como `candidate` y sube su mandato. (ii) Sin Pre-Vote, al reconectar su mandato inflado depone al líder estable en ≥ 80 % de las pruebas; hueco al reparar 0,6–1,2 s. Si el hueco medio > 1,2 s pesa a favor de Pre-Vote |

| Serie | n | Hueco al reparar (mediana, rango) | Mandato del aislado | Exactamente-una-vez |
|---|---|---|---|---|
| Original | 5 | 0,774 s (0,644–0,960) | +9 a +12 sobre el inicial | OK 5/5 |
| Corregida | 5 | **0,666 s** (0,602–0,760) | no recogido en el resumen | OK 5/5 |

**Resultado:** el hueco cae dentro de 0,6–1,2 s en ambas series. En la serie original, el mandato final salta 9–12 unidades sobre el inicial en 5/5 pruebas, pero el líder **cambió de identidad solo en 2/5**: el mandato es mejor indicador de disrupción que la identidad (el mismo nodo puede volver a ganar). El aislado figura `candidate` y `follower`. **Decisión O1: Pre-Vote se difiere**, porque el criterio fijado a priori (hueco medio > 1,2 s) no se cumple: coste medido ≈ 0,67 s de escrituras detenidas por reparación, sin pérdida ni duplicados. Es un problema de disponibilidad, no de safety.

## M4 — F5: líder aislado

| | |
|---|---|
| **Predicción** | El líder aislado deja de serlo: mediana ≈ 0,75 s, máx ≤ 1,05 s (RAFT.md §8, cota 2 × `ElectionMin`). Ninguna escritura enviada al aislado se confirma. Hueco al reparar 0,6–1,2 s |

| Serie | n | Abdica (mediana, mín, máx) | Hueco al reparar | Exactamente-una-vez |
|---|---|---|---|---|
| Original (sesgada) | 5 | 1,563 s (0,939–1,595) | 0,703 s | OK 5/5 |
| Corregida (muestreo 50 ms) | 5 | **0,543 s** (0,478–0,911) | **0,673 s** | OK 5/5 |

**Veredicto:** el máximo (0,911 s) **cumple** ≤ 1,05 s. La mediana 0,543 s queda **por debajo** de la predicción (≈ 0,75): **predicción fallada por exceso de pesimismo**. CheckQuorum comprueba cada 500 ms, así que la abdicación llega entre 0 y 500 ms más el resto del periodo. Los 1,56 s de la serie original eran cuantización (≈ 0,33 s por muestra) más la latencia de `exec`. El hueco al reparar cumple.

## M5 — F6: partición simétrica `[2 nodos] | [3 nodos]`

| | |
|---|---|
| **Escenario** | `f6_partition.sh` durante 7 s con un escritor atado a la minoría (`GroupWriter`, que nunca sigue pistas fuera de su grupo) y otro a la mayoría; luego `f7_heal.sh`. Dos series de 5 pruebas: líder en la minoría y líder en la mayoría |
| **Afirmación (CP)** | La minoría no confirma nada y responde 503; la mayoría sigue; tras reparar el estado converge sin pérdidas ni duplicados |

**Predicciones (escritas antes de ejecutar).** P1: nuevo líder en la mayoría en ≤ 1,1 s (mediana 0,5–0,9). P2: 0 acks de la minoría. P3: el líder en la minoría abdica en ≤ 1 s. P4: solo 503, nunca 2xx. P5: exactamente-una-vez OK. P6: hueco al reparar 0,6–1,2 s.

| Predicción | Resultado |
|---|---|
| **P2 (safety)** | **Cumple 10/10.** 0 acks de la minoría; ningún id enviado a la minoría existe en el estado final. La minoría era alcanzable desde el host (`minoria_alcanzable_desde_host = true`), así que el rechazo no es un artefacto de red. En la prueba suelta: 114 intentos a la minoría, todos `not_leader` |
| **P4** | Cumple: la única clase de respuesta observada en la prueba suelta fue `not_leader` (503) |
| **P5 (safety)** | **Cumple 10/10:** exactamente-una-vez OK. En la prueba suelta: 2 909 confirmados, 2 909 en el estado, 0 perdidos, 0 duplicados |
| P1, P3 | **No evaluables con este arnés.** El `TRIGGER` de F6 se toma al terminar los 10 `connect/disconnect` (≈ 3 s después de empezar el corte). La abdicación (0,03 s) y algunos nuevos líderes (0,016 s) ocurrieron antes de ese instante; los valores 0,03 s y ≈ 10 s del JSON son artefactos del origen de tiempos y **no deben citarse**. Única cifra interpretable: con el líder ya en la mayoría, mediana 0,635 s hasta la elección posterior. La abdicación por CheckQuorum se mide en M4 |
| P6 | **Fallada, medida contaminada.** Hueco al reparar 0,9–4,0 s (mediana ≈ 2,8 s). `f7_heal.sh` tarda 3,6 s (medido) reconectando cinco nodos uno a uno y el escritor mide esa ventana. No se usa para decidir Pre-Vote. Los nuevos líderes aparecen a 9,4–12,8 s, durante o justo después del heal |

**Incertidumbre restante:** sin un trigger anterior al corte no se separa el coste del script del coste de Raft; 5 pruebas por serie; un solo host.

---

## Lo que estos experimentos NO cubren

- **Un solo host** (12 CPU lógicas, 15 GiB, 5 contenedores): los contenedores no son dominios de fallo físicos independientes.
- **Potencia estadística baja:** n = 5 a 12 por celda; ningún p95 es fiable y no se comparan variantes entre sí.
- **Campaña original sobre WAL acumulado;** la corregida, sobre volúmenes limpios.
- **Snapshots e InstallSnapshot** (entregable 8): recortados; el log crece sin compactar durante estos experimentos (≈ 160 entradas por prueba de F1).
- **Pérdida y retraso de red** (F3/F4) sobre `meta`; fallo de disco; tercer fallo; Pre-Vote.
- **Transporte HTTP de Raft:** probado con tests y en el clúster, pero sin mutantes (ver `MUTANTES_BLOQUE_2.md`).
- Los tiempos de `docker kill` (nodo completo) y de partición son **cotas superiores** (el trigger es previo al comando o posterior a su finalización, según el script).
