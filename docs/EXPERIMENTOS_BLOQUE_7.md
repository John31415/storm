# STORM — Experimentos del Bloque 7 (27 dic 2026)

Script: `scripts/experiments/b7_pending.py`, con las predicciones confirmadas en el commit `fe47fa0`, antes de medir. Datos: `experiments/fase3/`. Un host, 5 nodos, jobs `mlp` sobre digit-recognizer, n = 1 por escenario (`par-ww` se ejecutó dos veces).

| Escenario | Qué cae | Predicciones | Hasta `attempt 2` |
|---|---|---|---|
| `par-ww` | dos procesos `worker` | 8/8 (dos veces) | 7,2 s |
| `par-aa` | dos `api` | 7/7 | — |
| `par-sw` | un `store` y el `worker` que entrena | 8/8 | 7,0 s |
| `par-sa` | un `store` y un `api` | 7/7 | — |
| `par-wa` | el `worker` que entrena y un `api` | 8/8 | 7,5 s |
| `par-ms` | el `meta` líder y un `store` | 7/7 | — |
| `nodos` | el nodo líder y otro que entrena | 8/8 | 8,9 s |
| `runners2` | dos runners | 8/8 | 7,0 s |
| `runners5` | los cinco runners | 8/8 | 6,8–7,7 s |
| `f3` | 300 ms de retraso saliente en el nodo que entrena | 7/7 | — |
| `f4` | 20 % de pérdida saliente en el nodo que entrena | 6/6 | — |

Las 82 predicciones de la ejecución completa se cumplieron.

## Lo que las predicciones no miraban

Eventos `became_leader` posteriores a la inyección: `f3`, 14 en unos 52 s (mandato 3 → 72; el nodo lento era el líder inicial); `f4`, 11 en 57 s (el nodo con pérdida no era el líder inicial y lo fue varias veces después). En `f3` y `f4` no hubo `worker_expired` ni `self_lease_expired`. La causa propuesta (plazo de RPC de 300 ms y ausencia de Pre-Vote) no está verificada.

## Límites del instrumento

Solo se cuentan como operaciones de cliente las lecturas de jobs durante el fallo. No se midió la duración de los huecos sin líder ni hubo un control independiente de que `netem` aplicara la magnitud pedida.
