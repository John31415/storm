# STORM — Resumen de estado, cierre del Bloque 6 (26 dic 2026)

## Hecho
- `docs/PARTICION.md` y predicciones commiteadas antes de medir (con dos adendas, también previas a sus medidas).
- Campaña sobre el clúster real: C6, BH, N1, N2, N3, heal, S1, S2 (`docs/EXPERIMENTOS_BLOQUE_6.md`).
- Tres correcciones del sistema: autoexpiración del worker (H6-3), conmutación del cliente ante 503 (H6-4), límite de peticiones en espera (H6-9).
- Dos correcciones del instrumento: F5 no era una partición; F6 perturbaba a la mayoría.
- Tests públicos con un comando: `bash scripts/test_public.sh` (`docs/PRUEBAS.md`). 497 tests de Python y Go en verde.

## Deudas
1. Sin medir: F3, F4 parcial, F8/F9 de red, arranque en frío, Pd.5, Pd.6, reparador bajo F16 o con `pull` colgado.
2. Un job `FAILED` sin causa identificada en la serie con instrumento defectuoso.
3. Límites de diseño: intentos agotados por inestabilidad del clúster; descarga de dataset sin segunda ronda; sin Pre-Vote ni snapshots.
4. `WORKERS.md` (W10) no menciona aún el vigilante; la corrección está en `DECISIONES.md`.
5. Preguntas al profesor sin respuesta (2).

## Archivos tocados
`internal/worker/{agent,agent_test}.go`; `src/storm/infrastructure/cluster/{meta_client,remote_cluster}.py`, `src/storm/api/settings.py`;
`scripts/{cluster_env.sh,test_public.sh}`, `scripts/faults/{f6_partition.sh,check_instrument_b6.sh}`, `scripts/experiments/{api_lib,b6_pred,b6_experiments}.py`;
tests `test_{experiments_lib,b6_predictions,b6_experiments,meta_client_waiters,fault_partition,public_map}.py`;
`docs/{PARTICION,EXPERIMENTOS_BLOQUE_6,PRUEBAS,DECISIONES,CONTEXTO_FASE2,FICHA_BLOQUE_6,RESUMEN_BLOQUE_6,PROMPT_BLOQUE_7}.md`.

## Declaración de IA (aporte del Bloque 6)
Claude Sonnet 5.6, asistente conversacional con un entorno de ejecución sin Docker. Aportó: diseño de partición, predicciones,
arnés, los tres arreglos, el cambio de `f6_partition.sh`, tests y documentos de cierre. Verificación propia: pytest parcial y
mutaciones; el test y arreglo del agente con Go 1.23 y un `clock` sustituto. El estudiante ejecutó la batería completa y toda
la campaña. Errores del asistente detectados al medir: el script de partición perturbaba a la mayoría; una afirmación
prematura sobre Pre-Vote; el arnés no guardaba por qué fallaba un job.
