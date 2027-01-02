# STORM — Workers: predicciones del Bloque 3

Copia literal de la sección 10 del documento de diseño de workers (`WORKERS.md`). Resultados en `workers.md`.

## 10. Predicciones (escritas el 15 dic, antes de cualquier código)

Instante del kill tomado **dentro** del contenedor (lección del Bloque 2). Las no evaluables se declaran, no se borran.

| # | Escenario | Predicción |
|---|---|---|
| P1 | F1 sobre un worker con un `mlp` en curso (kill del proceso `worker`; el grupo de procesos arrastra al runner) | `kill`→`attempt 2` asignado: **mediana 6,8 s**, rango 6,0–7,6 s. `kill`→`started` del attempt 2: mediana 7,4 s, máx < 9 s. El job termina `SUCCEEDED` con `attempt = 2`, **un solo modelo**, `started_at` del primer inicio |
| P2 | F2 (kill + `start-worker`) | La incarnation sube exactamente +1. Si el reinicio tarda menos que `lease_ms`, el job se reasigna antes de que venza el lease: `register`→`assign` ≤ 0,6 s. Un runner huérfano (si sobrevive) no produce modelo |
| P3 | F3 congelado > 7 s sobre un worker con job | Expira y el job va a otro worker. Al descongelar, el zombi recibe `409` en su siguiente latido y mata su runner en ≤ 1 s. **0 modelos duplicados**; todo commit del zombi, si llega, se rechaza |
| P4 | F16: 8 `tfidf_logreg` en ráfaga | Los 5 primeros caen en **5 workers distintos** (1 cada uno); reparto final {2,2,2,1,1}; lote completo **58–75 s** (Ray, 4 slots: 78,2 s en E3); 3 jobs esperan una segunda oleada |
| P5 | F16: 30 jobs en < 1 s | Se aceptan entre 16 y 22; el resto `queue_full` → 503 `submission_failed` sin crear job. No es exacto: depende de cuántos asignó el tick antes de que acabe la ráfaga |
| P6 | Durante F16 (60 s con 5 entrenamientos) | **0 elecciones espontáneas** de `meta` (con 1 slot queda una CPU libre). Si hay ≥ 1: reabrir D-3 y `ElectionMin` |
| P7 | Líder `meta` + worker con job caídos a la vez (el par más peligroso, CONTEXTO §5) | `attempt 2` asignado a los ≈ 7,5–9 s del kill (elección + gracia + lease). Sin pérdidas ni duplicados |
| P8 | Una elección de `meta` con workers sanos (F1 sobre el líder) | **0** `expire_worker` en los 15 s siguientes; ningún job pierde su attempt |

**Qué falsaría la tabla de §6:** P1 con mediana fuera de 5,5–8,0 s (rehacer `lease_ms`); cualquier `expire_worker` de un worker sano en P8 (la gracia no funciona); ≥ 1 elección en P6.
