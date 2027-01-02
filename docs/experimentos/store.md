# STORM — Experimentos del Bloque 4 (`store`): predicciones

**Escrito el 19 dic 2026, ANTES de ejecutar la campaña. Las predicciones no se modifican después:**
las que fallen se declaran fallidas y las que el instrumento no permita evaluar, «no evaluables».
Este documento debe estar en un commit anterior a cualquier ejecución (`git log` lo prueba).

Parámetros bajo prueba (`docs/STORE.md` §12): `STORM_META_REPAIR_TICK_MS`=2000,
`STORM_META_STORE_GRACE_MS`=5000, `STORM_META_ORPHAN_GRACE_MS`=30000, `STORM_META_REPAIR_PARALLEL`=2,
`STORM_STORE_RF`=3, `STORM_STORE_TRANSFER_TIMEOUT_MS`=60000. Clúster de 5 nodos con `docker run`,
2 CPU y 2,5 GB por nodo, sin reinicio automático. Cada escenario parte de `scripts/cluster_fresh.sh`.

## Instrumento y sus límites (declarados antes de medir)

- El instante de un `kill -9` de proceso se toma **dentro** del contenedor, en el mismo `sh -c` que el
  kill. Un `docker kill` de nodo no puede medirse así: se toma en el host justo antes (`a`) y justo
  después (`b`) de la orden; el tiempo se informa desde `a` (cota superior) y desde `b` (inferior).
- «Reparado» = el registro público (`GET /v1/models`, campo `artifact.replicas`) muestra 3 réplicas
  distintas y ninguna de las caídas. Se sondea cada 0,2 s: resolución ≈ 0,3 s (incluye la petición HTTP).
- «Físicamente presente» = inventario real de cada `store` (`storm-blobctl ls`), no el registro.
- Un contador que solo ve ceros necesita control positivo: R6 (0→3→0 con un huérfano creado a propósito)
  y R5 (los eventos `store_unreachable/reachable` deben aparecer aunque no haya reparación).
- La lectura de artefactos durante el fallo la hace `storm-blobctl get` desde un nodo vivo (verifica
  el SHA-256 de extremo a extremo) cada ~0,5 s.

## Predicciones

**R0 — Línea base de escritura y lectura.** Siembra de `ag-news` (35 MB) y `digit-recognizer` (123 MB)
con `seed-dataset`; un job `linear_regression`.
- Cada dataset queda con **exactamente 3 réplicas** físicas = las del registro. Un `get` desde un nodo
  que **no** tiene copia devuelve los mismos bytes (checksum verificado).
- Tiempo de siembra: 35 MB entre 1 y 8 s (mediana 2,5 s); 123 MB entre 2 y 20 s (mediana 7 s).
  **Se falsa** si 123 MB tarda ≥ 60 s (el plazo de transferencia no bastaría).
- El artefacto del job tiene 3 réplicas distintas = presentes físicamente en esos 3 nodos y solo en ellos;
  se lee desde los 5 nodos.

**R1 — F1 sobre un `store` con un artefacto durable (n=5).** `kill -9` del `store` de una réplica.
- Reparado en **6,0–8,8 s** (mediana 7,2 s) desde el kill. Razón: primer sondeo fallido en (0, 2] s,
  más 3 ticks de 2 s hasta que `DownFor` ≥ 5 s (4 ticks de ~2,0 s dan 6,0 s), más copia de ~1 MB (< 0,5 s).
- El registro **no cambia** antes de 6 s.
- El artefacto es legible el **100 %** de las muestras durante todo el fallo.
- Tras reparar: 3 réplicas distintas, ninguna la caída; físicas = registradas.
- Al revivir el `store` caído: su copia queda como **excedente** (4 copias físicas, 3 registradas) y
  **ningún** `orphan_deleted` de esa clave.

**R2 — Doble fallo: dos `store` (procesos) a la vez (n=5).** Dos de las tres réplicas.
- Legible el 100 % de las muestras (queda 1 copia). Reparado en **6,2–9,2 s** (mediana 7,5 s).
- Un job **nuevo enviado durante el fallo** termina `SUCCEEDED` con réplicas = **exactamente los 3
  nodos con `store` vivo** (RF=3 cabe justo).

**R3 — Doble fallo: dos nodos completos (n=3).** Se matan dos réplicas (incluido el líder de `meta` si es
réplica). Quedan 3 meta (quórum), 3 workers, 3 store.
- Legible el 100 % desde un superviviente. Reparado en **6–12 s** (si cae el líder: +0,5–2 s por la
  elección y el reinicio de la gracia, mediana 9 s; sin líder, mediana 7,5 s).
- Un job nuevo enviado tras los kills termina `SUCCEEDED` con réplicas = los 3 nodos vivos.
  (Con elección en curso, `create_job` puede tardar unos segundos: se reintenta hasta 30 s.)

**R4 — Mixto: un nodo completo + el `store` de otro nodo (n=3).** Mismas afirmaciones que R3 y mismos rangos.

**R5 — F2 dentro de la gracia (n=5).** `store` de una réplica muerto 2 s y revivido.
- **0** eventos `blob_repaired` desde el kill; el registro **no cambia**; el `store` vuelve a responder
  su inventario en ≤ 6 s desde el kill.
- Control positivo: aparecen ≥ 1 `store_unreachable` y ≥ 1 `store_reachable` en el log del líder.

**R6 — Huérfanos (n=3).** Blob `models/<uuid-inexistente>/1/m` subido con `blobctl put`.
- Recuento 0 → **3** copias físicas → 0. Desaparece de los 3 `store` a los **30,0–32,6 s** de la subida
  (edad ≥ 30 s medida por el `store` + un tick de 2 s). 3 eventos `orphan_deleted` con razón `job_unknown`.
- **R6b (n=1):** blob `models/<job>/1/zzz` de un `mlp` en curso (attempt vigente) **se conserva**
  mientras el job siga `RUNNING` a los 38 s; tras `SUCCEEDED` se borra con razón `job_terminal` en
  ≤ 3 s. Si el job ya terminó a los 38 s, la primera parte es **no evaluable**.

**R7 — Corrupción (n=5).** Un byte volteado en el fichero de una réplica (mismo tamaño).
- Una lectura desde ese nodo **tiene éxito** (pasa a otra réplica) y el fichero queda apartado como
  `.corrupt-*`. Su `store` vuelve a tener el blob verificado en **≤ 4,5 s** desde esa lectura (un tick de
  2 s + copia; sin gracia porque el `store` responde y no tiene el blob).

## Qué no se prueba en este bloque (límites)

Tres fallos de `store`; partición de red (Bloque 6); corrupción de un blob que nadie lee (sin scrub);
recolección de excedentes y del caché de datasets; carga sostenida mientras se repara (F16 sobre el
reparador); `max_attempts` agotado por fallos de subida.


---

# Adenda posterior a la medida (20 dic 2026, escrita ANTES de repetir R1 y R2)

## Qué se midió y qué se concluyó (series originales, conservadas)

- R1 (2.ª serie): T = 7,73 / 7,72 / 7,31 / 9,57 / 11,82 s con 2 / 4 / 6 / 8 / 10 blobs registrados.
  R2 (2.ª serie): T = 7,41 / 8,41 / 7,20 / 7,21 / 15,39 s con 2 / 5 / 8 / 11 / 14 blobs.
- Los eventos `blob_repaired` salen **en pares separados por ≈ 2,04 s** (p. ej. 7408 7415 | 9452 9460 |
  11499 11506 ms): es el tope `Parallel`=2 por tick de 2 s. Cuando el trabajo cabe en un tick, T queda en
  7,2–8,4 s (dentro de lo predicho); el atípico es la cola del backlog con el modelo actual repartido al final.
- **Conclusión:** mis predicciones R1/R2 describían un artefacto en riesgo y no contaban el backlog
  que el propio arnés acumula. No es un fallo de seguridad (lecturas 100 %, registro correcto), es una propiedad
  de rendimiento del diseño: el reparador repara `Parallel` blobs por `Tick` aunque quede trabajo.

## Cambio de diseño (posterior a la medida; las predicciones originales NO se tocan)

1. `NextWait`: si un tick reparó algo y quedó trabajo, el siguiente ocurre a `Busy`=200 ms, no a 2 s.
   Sin avance (pulls fallando, no es líder) se mantiene el tick normal (sin bucle caliente).
2. `PlanRepair` ordena por riesgo: primero los blobs con menos copias confirmadas.

## Predicciones R1' y R2' (mismos escenarios, n=5, con `STORM_EXP_TAG=-post`)

- **P-a.** El tiempo hasta reparar el modelo actual queda en **7,0–10,0 s (mediana 7,6 s) en TODAS las
  iteraciones**, incluida la de 14 blobs registrados (antes, 15,39 s).
- **P-b.** En cada iteración, el intervalo entre el primer y el último `blob_repaired` es **≤ 2,0 s**
  (antes, hasta 9,3 s en R2).
- **P-c.** Cuando el trabajo cabe en un tick (iteraciones 0–1), T no empeora: 7,2–8,4 s.
- **Se falsa** si algún T > 10,0 s o algún intervalo > 2,0 s. Si el modo rápido causara carga excesiva
  se vería como `repair_scan` a ~5 por segundo en el log del líder durante la ráfaga (esperado, acotado
  por `Parallel`); no se predice efecto en lecturas (siguen al 100 %).


---

# Resultados (20 dic 2026)

Las predicciones de arriba se fijaron en el commit `a241a2c`, antes de medir. Las series se conservan todas en `experiments/fase2/store/` (JSON crudo y logs). «post» = tras el cambio del reparador descrito en la adenda (`NextWait` + orden por riesgo). Campaña: un clúster limpio por escenario, 5 nodos en un solo host, `docker kill` / `kill -9`.

## Cuadro de predicciones

| ID | Predicción | Observado | Veredicto |
|---|---|---|---|
| R0 | 3 réplicas = físicas; 35 MB en 1–8 s; 123 MB en 2–20 s (falsa si ≥ 60 s); lectura desde un nodo sin copia | 3 = 3 siempre (8/8); 35 MB: 0,98–1,13 s; 123 MB: 1,74–1,87 s; lectura OK; job con 3 réplicas legibles desde los 5 nodos | **Cumple** lo esencial. Los tiempos quedaron **por debajo** del rango (0,98 s < 1,0 s; 1,7 s < 2 s): estimación pesimista |
| R1 | Reparado en 6,0–8,8 s (mediana 7,2); registro intacto a 3 s; lecturas 100 %; excedente sin borrar | 1.ª serie: 6,29 / 6,29 / 6,29 / 9,39 / 11,04. 2.ª: 7,73 / 7,72 / 7,31 / 9,57 / 11,82. Lecturas 100 %, registro intacto a 3 s, 4 copias tras revivir, 0 borrados | **Parcial.** Cumple lo de seguridad; el tiempo se rompe con el backlog (ver hallazgo) |
| R2 | Reparado en 6,2–9,2 s; job nuevo en los 3 nodos vivos | 1.ª serie: mediana **10,17 s** (7,70–14,12). 2.ª: 7,41 / 8,41 / 7,20 / 7,21 / **15,39**. Lecturas 100 %; job nuevo en los 3 vivos (10/10) | **Falla en tiempo** (primera serie); cumple en seguridad |
| R3 | 6–12 s (con líder caído +0,5–2 s) | 8,70–11,64 s (mediana 9,08), líder caído en 3/3; lecturas 100 %; job nuevo en los 3 vivos (3/3) | **Cumple** |
| R4 | 6–12 s | 7,03–10,52 s; lecturas 100 %; job nuevo en los 3 vivos (3/3) | **Cumple** |
| R5 | 0 `blob_repaired`; registro intacto; vuelta ≤ 6 s; control positivo | 0 reparaciones; intacto 5/5; vuelta 2,5–3,1 s; 1 `store_unreachable` + 1 `store_reachable` por run | **Cumple**, con control positivo |
| R6 | 0→3→0 copias; desaparece a los 30,0–32,6 s; 3 `orphan_deleted` con `job_unknown` | 0→3→0 (3/3); 30,51–31,40 s; 3 eventos, `job_unknown` | **Cumple**, con control positivo |
| R6b | Se conserva con el job `RUNNING` a los 38 s; tras `SUCCEEDED` se borra ≤ 3 s con `job_terminal` | Evaluable; conservado en 3 nodos; borrado a 1,73 s, `job_terminal` | **Cumple** (n=1) |
| R7 | Lectura OK; `.corrupt-*`; el `store` de la víctima recupera el blob ≤ 4,5 s | Lectura OK 5/5; `.corrupt-*` 5/5; «presente de nuevo» solo en **3/5** (0,51–1,65 s) | **Parcial, mal formulada:** en 2/5 el reparador copió a **otro** nodo |
| R7b (post-hoc) | Registro con 3 réplicas = copias físicas íntegras ≤ 4,5 s | 2,37–3,65 s; físicas = registro 5/5; la víctima siguió en el registro 2/5 | **Cumple** |

## Hallazgo: el tiempo de reparación dependía del backlog

Los eventos `blob_repaired` salían **en pares separados por ≈ 2,04 s** (p. ej. 7408 y 7415 | 9452 y 9460 | 11499 y 11506 ms): el tope `Parallel`=2 por tick de 2 s. Con 10 blobs registrados el modelo actual (el más reciente en el plan) se reparaba en el penúltimo tick; con 14, en el quinto (15,39 s). Mis predicciones describían un artefacto en riesgo y no contaban el backlog que el propio arnés acumula. No fue un fallo de seguridad. Cuando el trabajo cabía en un tick, T estaba en 7,2–8,4 s, dentro de lo predicho.

**Cambio posterior a la medida** (adenda): si un tick reparó algo y queda trabajo, el siguiente va a los 200 ms; orden por riesgo. Predicciones R1'/R2' escritas **antes** de repetir (commit `e8856d7`).

| | Predicción R1'/R2' | Observado (n=5 por escenario) | Veredicto |
|---|---|---|---|
| P-a | T del modelo actual en 7,0–10,0 s en todas las iteraciones (mediana 7,6 s) | R1: 7,10–8,13 (mediana 7,52). R2: 6,47–8,12 (mediana 7,50). Con 10 y 14 blobs: 7,52 s y 6,47 s (antes 11,82 y 15,39) | **Cumple** la cota superior y la independencia del backlog; **falla la cota inferior** en una iteración (6,47 < 7,0) |
| P-b | Primer a último `blob_repaired` ≤ 2,0 s | máximo 0,985 s (9 reparaciones). Antes: 6,15 s | **Cumple** |
| P-c | Con un tick de trabajo, T no empeora (7,2–8,4 s) | 7,10 / 7,72 (R1), 7,89 / 7,49 (R2) | **Cumple salvo 7,10 s** (0,1 s bajo la cota) |

**Regresión tras el cambio** (R0, R3–R7b repetidos, `-post`): R0 igual; R3: 7,94–8,52 s (mediana 8,21) con el líder caído en 1/3; R4: 7,13–7,68 s; R5: 0 reparaciones, vuelta 2,5–3,1 s; R6: 30,49–32,00 s (3 eventos `job_unknown`, 0→3→0); R6b: evaluable, borrado a 0,25 s; R7b: 2,47–3,62 s, víctima en el registro 5/5. Lecturas 100 % y job nuevo en exactamente los nodos vivos en todos los escenarios.

## Incertidumbre restante y límites

- n = 3–5 por escenario; un solo host con red Docker local; `kill -9` y `docker kill` no son pérdida de paquetes ni partición (F4–F6 sobre `store`: Bloque 6).
- Resolución: sondeo del registro cada 0,2 s (≈ 0,3 s con la petición); `holders()` tarda ≈ 1,3 s (R7b/R0); `docker kill` acotado entre `a` y `b` (≈ 0,5 s).
- La carga del reparador en modo rápido (`Busy`=200 ms) no se midió bajo F16 ni con cientos de blobs; el tope es por número de copias, no por bytes.
- En la 1.ª serie de R1 tres valores salieron iguales al milisegundo (6,289 s). **No lo he explicado**; no cambia ninguna conclusión.
- R7 original quedó mal formulado y se conserva así; R7b es post-hoc.
- Tres fallos simultáneos de `store`, la corrupción de un blob que nadie lee, la recolección de excedentes y la partición de red no se han probado.
