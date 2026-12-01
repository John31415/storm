# Predicciones de la campaña de la Fase 1

Este fichero se escribe y se commitea **antes** de ejecutar la campaña definitiva. Cada ejecución guarda en su `meta.txt` el commit de este fichero, de modo que la fecha de las predicciones queda registrada.

**Transparencia.** Estas predicciones no son ciegas. Se formulan después de una campaña piloto (29-30 de noviembre) cuya evidencia quedó incompleta (logs sobrescritos, un log vacío) y por eso se repite entera. El piloto informó E0, E1, E2 y E3. Para E2b y E2c solo hay indicios: E2b se basa en 10 artefactos huérfanos hallados en la BD de desarrollo, y E2c es una pregunta abierta del piloto.

**Condiciones.** Clúster recién creado con `scripts/cluster_up.sh`; el frontend y cualquier otro cliente de la API, cerrados (una consulta sincroniza los jobs y estropea E2, E2b y E2c); el equipo sin otras cargas pesadas. Orden: `experiments/fase1/run_all.sh`.

**Criterio general.** Una predicción se da por **falsada** si el resultado cae fuera del rango indicado, y se documenta tal cual, sin ajustar el rango. Los experimentos se ejecutan una vez en la campaña; si un resultado es dudoso se repite y se conservan ambas ejecuciones.

---

## E0 — Línea base (F0)

**Workload.** Un job `tfidf_logreg` (AG News train) solo en el clúster, 3 repeticiones seguidas.
**Afirmación bajo prueba.** Un job aislado tiene una duración estable que sirve de referencia.

| # | Predicción | Falsada si |
|---|---|---|
| 1 | La duración media por job está entre 20 y 30 s | La media queda fuera de 20-30 s |
| 2 | La dispersión entre las 3 repeticiones es menor del 15 % | Es mayor del 15 % |
| 3 | Las 3 repeticiones se ejecutan en el mismo worker | Cambian de worker |

---

## E3 — Concurrencia con saturación

**Workload.** 8 jobs `tfidf_logreg` enviados en ráfaga sobre 4 CPU.
**Afirmación bajo prueba.** Ray encola el excedente, STORM lo refleja como `PENDING` y luego `RUNNING`, y los 8 jobs terminan.

| # | Predicción | Falsada si |
|---|---|---|
| 1 | Los 8 jobs terminan `SUCCEEDED` | Alguno acaba `FAILED` |
| 2 | Durante ≥ 20 s se observan 4 `RUNNING` y 4 `PENDING` | Nunca se ven 4 y 4 |
| 3 | `ray status` en pleno proceso muestra 4,0/4,0 CPU en uso | Muestra otro uso |
| 4 | El lote completo tarda entre 55 y 75 s | Queda fuera de ese rango |
| 5 | Cada job tarda entre un 10 % y un 45 % más que la media de E0 | Tarda menos del 10 % o más del 45 % más |
| 6 | El reparto es exactamente 4 y 4 entre los dos workers | Otro reparto |

---

## E2 — Reinicio ordenado de la API con un job en ejecución (F2)

**Workload.** 1 job `mlp` (~50 s). Reinicio con `docker restart storm-api` (SIGTERM) a los ~5 s de estar `RUNNING`.
**Afirmación bajo prueba.** Un job en vuelo sobrevive al reinicio de la API.

| # | Predicción | Falsada si |
|---|---|---|
| 1 | Antes del reinicio la BD muestra el job `PENDING` (nadie lo consultó) | Muestra otro estado |
| 2 | Ray marca la tarea `FAILED` con `WORKER_DIED` en menos de 2 s desde el reinicio | Tarda más, o la tarea sigue `RUNNING` |
| 3 | La primera consulta posterior devuelve `FAILED` con "Ejecución perdida: el executor no la reconoce" | Devuelve otro estado o error |
| 4 | A los 100 s no existe `artifacts/models/<job>` y no hay modelo | Aparece el artefacto o el modelo |

---

## E2b — Reinicio de la API con el job ya terminado y sin consultar (F8)

**Workload.** 1 job `linear_regression` (segundos). El script espera a que aparezca el artefacto **sin** consultar el job, y entonces reinicia la API.
**Afirmación bajo prueba.** Un trabajo terminado en el worker llega a convertirse en modelo aunque la API se reinicie antes de consultarlo.

| # | Predicción | Falsada si |
|---|---|---|
| 1 | Ray ve la tarea `FINISHED` y el artefacto existe en disco | Ray no la ve terminada o falta el artefacto |
| 2 | La BD, sin sincronizar, muestra el job `PENDING` | Muestra otro estado |
| 3 | La primera consulta tras el reinicio devuelve `FAILED` con "Ejecución perdida: el executor no la reconoce" | El job llega a `SUCCEEDED` con modelo |
| 4 | No hay modelo del job, pero el artefacto sigue en disco (huérfano) | Hay modelo, o el artefacto desaparece |
| 5 | Al reenviar el job, termina `SUCCEEDED` con modelo versión 1 y el artefacto del primero sigue huérfano | El reenvío falla o recoge el artefacto antiguo |

---

## E2c — Cierre brusco de la API con un job en ejecución (F1)

**Workload.** 1 job `mlp` (~50 s). `docker kill storm-api` (SIGKILL) a los ~5 s de estar `RUNNING`; la API no se reinicia hasta que la tarea deja de estar `RUNNING`.
**Afirmación bajo prueba.** Sin cierre ordenado, la tarea se comporta como en E2.

Confianza media: es la pregunta abierta del piloto. Hipótesis de trabajo: Ray Client conserva la sesión un periodo de gracia antes de cerrar el driver.

| # | Predicción | Falsada si |
|---|---|---|
| 1 | La tarea **no** muere al instante: sigue `RUNNING` al menos 10 s tras el kill | Muere en menos de 5 s (como en E2) |
| 2 | La tarea muere (`FAILED`, `WORKER_DIED`) entre 15 y 60 s tras el kill | Sobrevive hasta `FINISHED`, o muere fuera de ese rango |
| 3 | No existe artefacto del job | Existe artefacto (caso huérfano) |
| 4 | Tras `docker start`, la primera consulta devuelve `FAILED` por "Ejecución perdida" | Devuelve otro estado |

---

## E1 — Crash de un worker con un job en ejecución (F1)

**Workload.** 1 job `mlp`. `docker kill` del contenedor del worker que lo ejecuta, a los ~5 s de estar `RUNNING`; después `docker start` y un job de recuperación.
**Afirmación bajo prueba.** Con `max_retries=0`, la muerte del worker no deja el registro inconsistente ni un artefacto a medias, y el clúster vuelve a aceptar trabajo.

| # | Predicción | Falsada si |
|---|---|---|
| 1 | Ray marca la tarea `FAILED` con `NODE_DIED` en menos de 1 s desde el kill | Tarda más de 1 s |
| 2 | El job se ve `FAILED` en la primera consulta, en menos de 2 s, con el texto de Ray en `error` | Tarda más de 5 s o no muestra el texto de Ray |
| 3 | No existe artefacto, no hay modelo y no hay ficheros ajenos a `model.joblib` | Existe alguno |
| 4 | Ray y `GET /workers` siguen dando la víctima por `ALIVE` al menos 10 s tras el kill | La dan por muerta antes de 10 s |
| 5 | Ray marca el nodo `DEAD` entre 20 y 40 s tras el kill (~29 s) | Lo marca antes de 10 s o después de 60 s |
| 6 | Tras `docker start`, hay 2 workers vivos en menos de 20 s | Tarda más de 30 s |
| 7 | El job de recuperación termina `SUCCEEDED` | Falla |