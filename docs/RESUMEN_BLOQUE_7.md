# STORM — Resumen de estado, Bloque 7 (cerrado el 27 dic 2026)

## Hecho
- Informe de arquitectura (`INFORME.md`) con las cinco secciones del modelo.
- Declaración de IA (`IA_USO.md`), README, comparación Ray/nativo y ficha de defensa global.
- Rama `ray-prototype` creada en `ad0935a`; `main` avanzada a la versión nativa.
- Reintento ante muerte externa del runner y liberación del hueco del intento perdido.

## Verificación
- `scripts/test_public.sh` en verde (Go y 497 tests de Python).
- Mutación: sin ignorar el intento abandonado, falla `TestAgentDropsAttemptWhenRunnerIsKilled`.
- `TestPlanTickReassignsWhenEveryWorkerLostItsAttempt` falló antes del arreglo y pasa después.
- Clúster: un runner muerto acaba en `attempt 2`, `SUCCEEDED`, un modelo (n = 1).
- Regresión final: `smoke_api.py` 13/13.

## Decisiones
- Solo se reintenta la muerte por señal; una salida con error sigue siendo terminal.
- `dataset_unavailable` no se reintenta: cambiaría el código de los fallos permanentes.

## Deudas
- Liberación del hueco: sin prueba en el clúster. Dos runners muertos a la vez: sin medir.
- `dataset_unavailable` terminal con una sola réplica viva.
- Un job `FAILED` sin explicar (serie con el instrumento defectuoso).
- `smoke_api.py` con `--dataset digit-recognizer` elige el CSV sin la columna `label`.
- Sin medir: F3, F4 parcial, F8/F9 de red.
- `IA_USO.md`: modelos de los Bloques 0 y 2 a 6.

## Archivos tocados
- `internal/worker/{agent.go,runner_exec.go,runner_killed_test.go,runner_dropped_test.go}`
- `internal/meta/{scheduler.go,scheduler_lost_test.go}`
- `docs/{INFORME,COMPARACION,IA_USO,FICHA_DEFENSA,PROTOCOLO,DECISIONES,CONTEXTO_FASE2,RESUMEN_BLOQUE_7,PROMPT_DEFENSA}.md`, `README.md`
- `experiments/fase2/workers/runner-killed-20261227.log`
