# STORM — Experimentos del Bloque 6: predicciones

**Escrito el 25 dic 2026, antes de ejecutar cualquier escenario de la campaña. Las predicciones no se
modifican después:** las que fallen se declaran fallidas y las no evaluables, «no evaluables».
Diseño y razones: `docs/PARTICION.md`. Los rangos se codifican en `scripts/experiments/b6_pred.py`
y un test comprueba que coinciden con estas tablas.

## Qué se sabía al escribirlas (declarado)

- Se había ejecutado `check_instrument_b6.sh`: con `network disconnect` el nodo no se resuelve a sí
  mismo; con `f6_partition.sh` sí, el puerto publicado sigue respondiendo y la interfaz pasa a `eth1`.
- **Antes de medir** se corrigieron dos defectos hallados leyendo el código: H6-3 (autoexpiración del
  worker) y H6-4 (cliente que no conmutaba ante 503). Estas predicciones describen el sistema ya corregido.

## Instrumento

- Las particiones usan `f6_partition.sh`, también para 4 \| 1. Las peticiones van desde el host a los
  puertos publicados de cada `api`; C6 comprueba que eso es válido.
- El corte no es instantáneo (10 órdenes de Docker). «Tras el corte» cuenta desde que terminan.
- Instantes de eventos: campo de tiempo de los logs de cada contenedor (mismo reloj del host).
- «Job largo»: dura >= 30 s en calma. Si termina antes del corte, las filas del worker son no evaluables.
- Para colocar el líder se mata y revive su proceso `meta` hasta que cae donde pide el escenario.
- n = 3 por escenario salvo C6 (1). Una fila se cumple si se cumple en las 3; se publican los 3 valores.

## C6 — Control del instrumento (se ejecuta primero; si falla, no se mide)

Partición 3 \| 2 de 20 s sin carga, sondeada con `docker exec` desde un nodo de cada lado.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| C6.1 | 1 | 1 | la minoría NO alcanza ningún `meta` de la mayoría y SÍ los suyos |
| C6.2 | 1 | 1 | el puerto publicado de los 5 `api` responde desde el host durante el corte |
| C6.3 | 1 | 1 | tras el heal, los 5 nodos se alcanzan entre sí |

## N1 — 3 \| 2, líder de `meta` en la mayoría

`n1` en la minoría con un job largo en curso; modelo v1 desplegado y consultado en un `api` de la minoría justo antes; corte de 45 s; a los 5 s se despliega v2 en la mayoría.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| N1.1 | 0 | 0 | operaciones fallidas de un cliente en la mayoría |
| N1.2 | 1 | 1 | fracción de `GET /jobs` en la minoría con 503 `cluster_unavailable` |
| N1.3 | 4500 | 6500 | `GET /jobs` en la minoría: p50 ms |
| N1.4 | 0 | 0 | escrituras de la minoría presentes en el estado tras el heal |
| N1.5 | 1 | 1 | fracción de inferencias v1 en la minoría con 200 que empiezan <= 20 s tras el corte |
| N1.6 | 1 | 1 | fracción de inferencias v1 en la minoría con 503 que empiezan >= 31 s tras el corte |
| N1.7 | 1 | 1 | a los 20 s ningún blob registrado lista un nodo de la minoría |
| N1.8 | 1.0 | 600 | s entre `self_lease_expired` en la minoría y `job_assigned` del attempt 2 |
| N1.9 | 1 | 1 | el job termina SUCCEEDED con exactamente un modelo |

## H — Heal (F7), medido al final de N1, N2 y N3

Se dejan de enviar inferencias a la minoría 6 s antes del heal.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| H.1 | 0 | 10 | s hasta que los 5 `meta` tienen el mismo `last_applied` |
| H.2 | 0 | 30 | s hasta 5 workers ALIVE |
| H.3 | 0 | 0 | operaciones fallidas de la carga de la mayoría en los 10 s tras el heal |
| H.4 | 0 | 3000 | latencia máxima de esa carga en esos 10 s, ms |
| H.5 | 30 | 100 | `term` ganado por un seguidor aislado durante el corte (solo 3 \| 2 y 4 \| 1 con seguidor) |
| H.6 | 200 | 1200 | hueco medio sin líder al reparar, ms (criterio de Pre-Vote: > 1200 obliga a implementarlo) |
| H.7 | 1 | 1 | primera inferencia v1 tras el heal en la ex minoría: 503 (H6-7) |
| H.8 | 0 | 10 | s hasta que la ex minoría responde 409 `model_not_deployed` a v1 |
| H.9 | 0 | 0 | `orphan_deleted` de una clave registrada |
| H.10 | 1 | 1 | copias físicas de v1 - réplicas registradas == réplicas originales que estaban en la minoría |

## N2 — 3 \| 2, líder de `meta` en la minoría

Igual que N1, sin job largo ni v2.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| N2.1 | 0 | 0 | operaciones fallidas de un cliente en la mayoría |
| N2.2 | 0 | 5000 | latencia máxima en la mayoría, ms |
| N2.3 | 0 | 3 | s desde que termina de aplicarse el corte hasta `became_leader` en la mayoría |
| N2.4 | 0 | 0 | escrituras de la minoría presentes en el estado tras el heal |

## N3 — 4 \| 1, aislado el líder, que además ejecuta el job

`n1` líder y con el job largo. Cliente fijado a `n1` con y sin `failover_503`.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| N3.1 | 1 | 1 | cliente sin `failover_503`: fracción de `GET /jobs` fallidos |
| N3.2 | 0 | 0 | cliente con `failover_503`: operaciones fallidas |
| N3.3 | 4500 | 6500 | cliente con `failover_503`: latencia de su primera operación, ms |
| N3.4 | 1 | 1 | el job termina SUCCEEDED con exactamente un modelo |
| N3.5 | 0 | 0 | blobs de dataset nuevos tras un `POST /datasets` contra `n1` |

## BH — Agujero negro: `f4_loss.sh <nodo> 100` sobre el nodo que ejecuta el job

`n1` no líder, un solo job largo. `a` y `b` = instantes del host antes y después de aplicar `tc`.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| BH.0 | 900 | 2500 | control: ms que tarda en fallar una conexión desde otro nodo a `n1:7003` |
| BH.1 | 3.8 | 60 | s de `a` a `self_lease_expired` |
| BH.2 | -5 | 5.5 | s de `b` a `self_lease_expired` (H6-3 corregido) |
| BH.3 | 0.5 | 4 | s entre `self_lease_expired` y `job_assigned` del attempt 2 |
| BH.4 | 1 | 1 | el job termina SUCCEEDED con exactamente un modelo |

## S1 — F16: inundación de `POST /jobs` con quórum

600 `POST /jobs` con `Idempotency-Key` distinta a 20 por segundo contra los 5 `api`.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| S1.1 | 16 | 100 | jobs aceptados |
| S1.2 | 0 | 0 | rechazos que no sean 503 `submission_failed` por `queue_full` |
| S1.3 | 0 | 0 | violaciones de exactamente una vez (incluye rechazados que existan) |
| S1.4 | 0 | 3000 | latencia p95 de los `POST`, ms |
| S1.5 | 1 | 1 | todos los aceptados terminan SUCCEEDED |

## S2 — F16/F17: lecturas sin quórum (3 procesos `meta` caídos; fuera del nivel 2)

En un `api`: `GET /jobs` a 20 por segundo y una inferencia cacheada a 2 por segundo durante 25 s. Antes, la misma carga con quórum.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| S2.0 | 0 | 200 | control con quórum: p95 de la inferencia, ms |
| S2.1 | 1000 | 60000 | sin quórum: p95 de la inferencia, ms (> 1000 obliga al cortacircuitos) |
| S2.2 | 5000 | 60000 | sin quórum: p95 de `GET /jobs`, ms |
| S2.3 | 80 | 130 | intentos a `meta` por petición fallida, mediana (amplificación) |

## Fuera de este documento

F3 (nodo lento), F4 con pérdida parcial, F8/F9 a nivel de red, la ventana de arranque en frío y el
diagnóstico de Pd.5/Pd.6 tendrán una **adenda commiteada antes de medirlos**. No se prueban la
partición unidireccional ni la partición por proceso.

## Adenda (26 dic 2026): `S2` tras limitar las peticiones en espera

**Escrita después de medir `S2` y ANTES de cambiar el código.** Observado (n=1): `S2.1` = 36 339 ms,
`S2.2` = 38 408 ms, 26 de 50 inferencias con 503. Se cumple el criterio de `PARTICION.md` §7.

**Cambio previsto:** en `MetaClient`, como mucho 16 peticiones pueden seguir reintentando tras una
ronda fallida (o tras 1 s); las demás reciben 503 `cluster_unavailable` sin esperar. Se elige esto y no
un cortacircuitos porque este no actúa hasta que vence el primer plazo de 5 s. Mismo escenario, con
`b6_experiments.py s2 --post`.

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| P2.0 | 0 | 200 | control con quórum: p95 de la inferencia, ms |
| P2.1 | 0 | 1000 | sin quórum: p95 de la inferencia, ms |
| P2.2 | 1 | 1 | sin quórum: fracción de inferencias con 200 (vista de menos de 30 s) |
| P2.3 | 0 | 1000 | sin quórum: p50 de `GET /jobs`, ms |
| P2.4 | 4500 | 6500 | sin quórum: p95 de `GET /jobs`, ms (los 16 que esperan agotan el plazo) |
| P2.5 | 5 | 10 | intentos a `meta` por petición fallida, mediana |

## Adenda (26 dic 2026): el instrumento de partición afectaba a la mayoría

**Escrita ANTES de cambiar el script y de repetir `N1`, `N2` y `N3`.** `f6_partition.sh` movía los cinco
nodos a redes nuevas uno a uno: durante esos segundos la mayoría quedaba incomunicada entre sí y cambiaba
de IP (lo mismo al reparar). En las series medidas, workers sanos de la mayoría se autoexpiraron al cortar
y al reparar. **Esas series se conservan y se declaran como «corte con perturbación de la mayoría»**; no
describen una partición limpia. `C6` solo comprobaba el estado estable y no podía verlo.

**Cambio del instrumento:** solo se mueve el primer grupo (la minoría); el resto no se toca. Se repiten
`N1`, `N2` y `N3` (n = 3) con **las mismas predicciones**, más estos controles:

| ID | mín | máx | Qué se mide |
|---|---|---|---|
| C7.1 | 0 | 0 | `N1`, `N3`: `self_lease_expired` en nodos de la mayoría, del corte al final del heal |
| C7.2 | 0 | 0 | `N1`: `became_leader` mientras dura el corte |

**Criterio de Pre-Vote, fijado antes de repetir:** se implementa si la media de `H.6` sobre **las 9
corridas nuevas** de `N1`, `N2` y `N3` supera 1200 ms.

---

# Resultados (26 dic 2026)

Datos crudos en `experiments/fase2/particion/`. Las predicciones de arriba no se han modificado. Una fila se
cumple solo si se cumple en todas sus corridas. Cinco nodos en un solo host.

## Series válidas

| Escenario | n | Resultado | Valores observados |
|---|---|---|---|
| C6 control | 2 | cumple | 3/3 filas (antes y después de cambiar el script) |
| BH agujero negro | 3 | cumple todo | autoexpiración 4,08–4,41 s desde `b`; reasignación 2,06–2,21 s después; 1 modelo |
| N1 (3\|2, líder en mayoría) | 3 | cumple `N1.1`–`N1.9`, `C7.1`; **falla `C7.2`** | mayoría 0 fallos de 88–90; minoría 503 a los 5,0 s; v1 vieja servida 15/15 y 503 8/8; reasignado 4,0–4,5 s después de la autoexpiración; `attempt=2` |
| N2 (3\|2, líder en minoría) | 3 | cumple salvo **`N2.3`** | 0 fallos de 100; máx. 246–472 ms; `N2.3` = −0,65 / −0,73 / 0,18 s |
| N3 (4\|1, líder aislado) | 3 | cumple todo | cliente sin conmutación: 100 % fallos; con ella: 0 de 69, primera 5,03 s |
| H heal (N1, N2, N3) | 9 | cumple todo | convergencia 0,55–1,07 s; workers 0,04–0,57 s; máx. 233–879 ms, 0 fallos; hueco sin líder 523–820 ms, **media 694 ms** |
| S1 `POST` a 20/s | 3 | cumple todo | 35–36 aceptados de 600; p95 1,09–1,63 s; 0 violaciones |
| S2 sin quórum, antes | 3 | cumple (predecía un defecto) | inferencia p95 36,1–36,4 s; 26/50 con 503; 120 intentos por petición |
| S2 sin quórum, después (`P2.*`) | 3 | cumple todo | inferencia p95 45–61 ms; 50/50 con 200; `GET` p50 14 ms, p95 5,0 s; 5 intentos |

## Filas falladas

- **`N2.3`** (mal formulada): contaba desde el final del corte, y la elección empieza mientras el corte se aplica.
- **`C7.2`** (instrumento): el segundo nodo de la minoría queda un instante en las dos redes. En las 3 corridas
  adopta el mandato nuevo y 7–30 ms después el líder de la mayoría se retira. Es una inferencia por orden de
  eventos (no se guardaron los votos). Sin operaciones fallidas. Muestra que sin Pre-Vote un nodo con
  conectividad parcial puede deponer a un líder sano.

## Series con el instrumento defectuoso (se conservan, no son evidencia de partición limpia)

`N1` (3), `N2` (3) y `N3` (1) anteriores a `n1-20261226T115240`: el script movía los cinco nodos y la mayoría
quedaba incomunicada unos segundos. Workers sanos se autoexpiraron, los jobs llegaron a `attempt=3`, `H.4`
llegó a 3,9 s, `H.6` a 2,5 s y **un job terminó `FAILED` en `attempt=2` (`n1-20261226T113428`), causa no
identificada**.

## Decisiones tomadas con los datos

- **Pre-Vote:** no se implementa (media de `H.6` = 694 ms < 1200, criterio fijado antes de repetir).
- **Snapshots:** no se implementan (convergencia ≈ 1 s < 5 s).
- **Cortacircuitos:** se sustituye por un límite de 16 peticiones en espera.

## No medido

F3 (nodo lento), F4 con pérdida parcial, F8/F9 a nivel de red, ventana de arranque en frío de un `api`,
Pd.5 y Pd.6, el reparador bajo F16 y con un `pull` colgado (H6-5), partición unidireccional y por proceso.
