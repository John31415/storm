# STORM — Ficha de defensa del Bloque 4 (`store`, réplicas, reparación y huérfanos)

Todo lo que sigue se sostiene con tests (`go test -race`), con la campaña R0–R7 del clúster real
(`docs/EXPERIMENTOS_BLOQUE_4.md`, datos crudos en `experiments/fase2/store/`) o se declara como no probado.

## 1. Qué problema resuelve este bloque

H2 completo (resultado terminado perdido) y el SPOF de `datasets/`: un artefacto reconocido por `meta` debe
sobrevivir a **cualquier par de fallos**, y lo que no esté registrado (huérfano) no debe acumularse.

## 2. Invariantes y dónde viven

| # | Invariante | Dónde | Cómo se falsaría (test) |
|---|---|---|---|
| I1 | Una clave nunca tiene dos contenidos en un `store` | `internal/store` `Put`: `link(2)` falla con `EEXIST` | `TestConcurrentConflictingPutsI1`: 50 PUT de 2 contenidos, `-race` |
| I2 | Un blob visible está completo y su hash es el aceptado | `Put`: temporal + `fsync` + `link` + `fsync` del directorio; `Open` borra `.tmp-*` | `TestCrashPointsI2`: caída en los 5 puntos de `Put`, reinicio, `Stat`/`Get` y reintento |
| I3 | Un `GET` nunca devuelve bytes con checksum distinto | `Get` recalcula el cuerpo contra la cabecera; si no coincide, aparta a `.corrupt-*` y da 500 | `TestGetDetectsCorruptionI3`; R7/R7b en el clúster (5/5 lecturas OK) |
| I4 | `Model` existe ⇒ al hacer commit tenía ≥3 réplicas distintas registradas | `State.commit` (cuenta determinista: `MinReplicas` lo estampa quien propone) + validación de ids en el borde HTTP | `TestCommitRequiresMinReplicasI4` (2 réplicas, repetidas, vacías, nil → rechazo y sin modelo); R0: 3 = 3 en 8/8 |
| I5 | `set_replicas` es compare-and-set e idempotente | `State.setReplicas` | `TestSetReplicasIsCompareAndSetI5`; `TestRepairerLosesTheCASRaceHarmlessly` |
| I6 | Si queda ≥1 copia confirmada y ≥3 `store` alcanzables y no hay más fallos, el registro vuelve a 3 réplicas (liveness) | `PlanRepair` + `Repairer` | `TestRepairerRestoresRFAfterTwoStoresFail`; R1–R4 (nunca se quedó sin converger) |
| I7 | Nunca se borra un blob registrado con su checksum ni el del attempt vigente de un job no terminal; nunca se pierde una réplica confirmada al reescribir el conjunto | `PlanOrphans`, `NextReplicas` | Propiedades con semillas: `TestPlanOrphansNeverDeletesLiveDataProperty`, `TestPlanRepairProperties`; R6b en el clúster |
| I8 | Un attempt obsoleto no puede registrar réplicas | Fencing de `commit` (Bloque 3) | Cubierto en B3; no se repite |
| I9 | Un líder con vista vieja no pisa al nuevo | CAS de `set_replicas` + Raft | `TestRepairerLosesTheCASRaceHarmlessly` |

## 3. Garantía de durabilidad (la que se defiende)

**Un artefacto es durable cuando ≥3 `store` distintos confirmaron tras `fsync` y un comando Raft `commit`
(aplicado en ≥3 `meta`) registró esas réplicas.** Antes de eso es un huérfano y se limpia; después sobrevive a
cualquier par de fallos de `store`/nodo (queda ≥1 copia) y se repara hasta 3 en 6,5–8,5 s (medido).
Lo que **no** garantiza: contenido íntegro de un blob que nadie lee (sin scrub); un tercer fallo dentro de la
ventana de reparación; que `meta` haya verificado los bytes (solo cuenta ids).

## 4. Qué se predice ante cada fallo

| Fallo | Predicción | Evidencia |
|---|---|---|
| Cae 1 `store` con el artefacto | Lecturas sin interrupción (quedan 2 copias); el registro no cambia durante la gracia; a los ≈ 7 s hay 3 réplicas en otros nodos; al volver, su copia es un excedente tolerado | R1 (lecturas 100 %, 7,1–8,1 s, 4 copias físicas, 0 borrados) |
| Caen 2 `store` a la vez | 1 copia suficiente; reparación a los 2 nodos restantes sin copia; un job nuevo termina en exactamente los 3 `store` vivos | R2 (10/10 jobs nuevos en los 3 vivos; 6,5–8,1 s) |
| Caen 2 nodos (con el líder de `meta`) | Quórum 3/5; elección; el nuevo líder reinicia la gracia; se repara a los 3 supervivientes | R3 (7,9–8,5 s; `create_job` esperó 0,5 s en una elección) |
| 1 nodo + el `store` de otro | Igual que el anterior | R4 (7,1–7,7 s) |
| `store` muerto menos de 5 s (F2) | **No** hay reparación | R5 (0 copias, 5/5; `unreachable` + `reachable` visibles) |
| Worker muere a mitad de subida | `attempt+1` en otro nodo; los blobs del attempt viejo son huérfanos y se borran a los ≥30 s | R6/R6b (lo mismo con un huérfano creado a propósito; el attempt vigente se conserva) |
| Un byte corrupto en una réplica | La lectura pasa a otra réplica; el fichero se aparta; el reparador restaura 3 | R7/R7b (5/5 lecturas OK; sano en 2,4–3,6 s) |
| Cae el líder de `meta` mientras se repara | La reparación se pausa; el líder nuevo reinicia la gracia y retoma | R3/R4 (líder caído incluido). El CAS impide dobles escrituras |
| Partición de red con `store` (F5/F6) | **No probado (Bloque 6).** Predicción: la mitad con el líder repara hacia sus `store`; los de la minoría se consideran caídos tras 5 s; la minoría no puede subir artefactos (menos de 3 `store`) y sus workers hacen `artifact_upload_failed`; al reparar quedan excedentes | — |
| ≥3 `store` caídos | **Fuera de garantía:** no se crean artefactos nuevos (`artifact_upload_failed`); los durables siguen legibles si queda una copia | solo test unitario (`TestPutFailsWithThreeDeadNodes`) |

## 5. Justificación de los parámetros

- **`min_replicas`=3, RF=3 exacto:** con 5 nodos y 2 caídas quedan 3 vivos; menos de 3 copias no sobreviven a un par adverso.
- **`store_grace_ms`=5000:** un timeout es sospecha. Si es menor, un `store` que solo reinicia provoca copias de más (coste, no corrupción);
  si es mayor, crece la ventana. R5: un reinicio tarda ≈ 3 s, por debajo de la gracia ⇒ 0 copias. Con tick de 2 s y detección en (0, 2] s,
  la reparación llega a 6–8 s (medido 6,5–8,1).
- **`repair_tick_ms`=2000 + `Busy`=200:** el tick fija la latencia mínima de detección; `Busy` evita que el backlog multiplique el tiempo
  (medido: 15,4 s → 6,5 s con 14 blobs). `Parallel`=2 acota la carga por tick.
- **`orphan_grace_ms`=30000, datasets 10 min:** protege la ventana entre subir y registrar; la edad la mide el propio `store`
  (no se comparan relojes). R6: 30,5–32,0 s.
- **`transfer`=60 s:** el mayor dataset (123 MB) se siembra en ≈ 1,8 s; margen amplio.

## 6. Puntos únicos de fallo

Ninguno para la lectura de blobs (cualquier réplica). Para escribir hace falta el quórum de `meta` (3/5) y ≥3 `store` vivos.
El reparador depende de que haya líder; si no lo hay, no se repara (y no se corrompe nada).

## 7. Preguntas de defensa previsibles

- **¿Por qué RF=3 exacto y no un quórum de escritura?** Con W=2 las dos copias podrían ser justo los dos nodos que caen. Con dos fallos quedan 3 vivos: RF=3 cabe justo.
- **¿Por qué no hace falta consenso para leer?** El contenido es inmutable y verificable por hash: no existen réplicas atrasadas. El consenso se reserva para el registro, que sí cambia.
- **¿Dónde se decide que algo es durable?** En `State.commit` (un comando Raft), con el recuento de réplicas estampado por el proponente para que `Apply` sea determinista.
- **¿Por qué el reparador está en el líder de `meta`?** Una sola entidad decide; el CAS de `set_replicas` hace inocuo a un líder viejo; no hace falta un segundo mecanismo de elección.
- **¿Por qué no se promueven los huérfanos?** Las métricas (que `commit` exige) viven solo en el worker que murió.
- **Modificar en vivo:** subir `STORM_META_STORE_GRACE_MS` a 8000 desplaza la ventana a ≈ 10–11 s; poner `STORM_META_REPAIR_BUSY_MS=0` reproduce el comportamiento previo (cola por backlog, 15 s con 14 blobs).
- **Una sugerencia de IA rechazada/corregida:** mi borrador proponía recalcular el checksum y cachearlo en memoria; no habría detectado corrupción tras un reinicio. Se cambió a una cabecera dentro del propio fichero.

## 8. Qué NO se ha probado (para no sobreafirmar)

Partición de red con `store`; tres fallos; carga sostenida o F16 sobre el reparador y el modo rápido; cientos de blobs; excedentes y caché de
datasets sin recolección; corrupción de un blob que nadie lee; n pequeños (3–5) y un solo host.
