# STORM — Declaración de uso de IA (Fase 2)

```yaml
ai_use:
  used: true
  tools:
    - "Claude (Anthropic). Bloque 7: Claude Sonnet 5.6, en chat con entorno para generar archivos"
    - "PENDIENTE: modelos y modalidad (chat o agente) de los Bloques 0 a 6, y cualquier otra herramienta"
  activities:
    - architecture discussion and design documents
    - implementation (Go and Python)
    - test generation
    - fault and workload experiment design
    - debugging
    - documentation and this report
  verification:
    - public deterministic tests (bash scripts/test_public.sh)
    - fault campaigns on the Docker cluster, with predictions written before running
    - manual mutations to check that tests fail (docs/MUTANTES_BLOQUE_2.md)
    - manual review by the author
```

## Qué significa la verificación

La salida de la IA se trató como hipótesis. Parte del código se escribió sin poder compilarlo en el entorno del asistente (Bloque 4, `docs/STORE.md`): la compilación y las pruebas se ejecutaron en la máquina del autor.

## Ejemplos de propuestas corregidas

| Propuesta inicial | Cómo se detectó | Corrección |
|---|---|---|
| Un solo CRC por registro del WAL | Revisión de la regla de recuperación: un bit dañado en `len` parecería una cola cortada | Dos CRC (cabecera y contenido), probado volteando bits |
| Matar el grupo de procesos arrastraba al runner | Lectura del experimento P1 (Bloque 3) | `Pdeathsig` y `TestRunnerDiesWhenAgentIsKilled` |
| Autoexpiración comprobada solo al empezar cada `Tick` | Lectura del código antes de la campaña de partición | Vigilante aparte y `TestSelfLeaseExpiresWhileHeartbeatHangs` |
| Cada inferencia esperaba 5 s sin quórum | Medida A7 (Bloque 5) | Modo degradado |
| El script de partición movía los cinco nodos | Resultados incoherentes en la mayoría (Bloque 6) | Mueve solo la minoría; las series defectuosas se conservan declaradas |

## Responsabilidad

El autor responde de todo lo entregado y debe poder explicarlo y modificarlo en la defensa.
