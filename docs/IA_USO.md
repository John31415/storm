# Declaración de uso de IA (acumulada por bloques)

Cada bloque añade una entrada. La responsabilidad de entender, probar, explicar y modificar lo entregado es del estudiante.

```yaml
ai_use:
  used: true
  tools:
    - "Claude Sonnet 5.5 (asistente conversacional, sin modo agente): Fase 1 y Bloque 1"
    - "Claude Sonnet 5.5 (asistente conversacional, sin modo agente): Bloques 0 y 2 a 6"
    - "Claude Sonnet 5.6 (chat que genera archivos y comandos; el autor los ejecuta): Bloque 7"
  blocks:
    - block: 1
      date: 2026-12-11
      activities:
        - architecture discussion (frontera Python-Go, protocolo, decisiones)
        - implementation (refactor Python, esqueleto Go, harness, nodeinit, scripts)
        - debugging (fallos de red en la construcción de la imagen, arnés de tests lento)
        - test generation (Python y Go)
        - experiment design (scripts de inyección de fallos)
        - documentation drafting
      verification:
        - 316 tests Python y 63 tests Go, estos últimos con -race y repetidos
        - tests de contrato ejecutados contra dos implementaciones (SQLite y FakeCluster)
        - clúster de 5 nodos levantado en Docker y fallos F1, F2, F3 (congelado), F4, F5, F6 y F7 observados a mano
        - shellcheck sobre los scripts de fallo
        - revisión manual del código y de los documentos generados
      known_limits:
        - parte de los scripts se validó con un docker simulado, no con el real
        - F4 y el retraso de F3 solo actúan sobre el tráfico saliente
    - block: 2
      date: 2026-12-15
      activities: [diseño de Raft y del WAL, implementación, generación de tests, diseño de experimentos, documentación]
      verification:
        - tests deterministas sobre red y reloj simulados
        - mutaciones manuales (docs/experimentos/raft-mutantes.md)
        - campaña en el clúster con predicciones escritas antes
      known_limits:
        - transporte HTTP de Raft sin mutantes
    - block: 3
      date: 2026-12-19
      activities: [diseño de membresía y scheduling, implementación del agente, tests, experimentos, documentación]
      verification:
        - campaña P1 a P8 con predicciones escritas antes
        - defecto del runner huérfano hallado al leer P1 y cubierto con un test
    - block: 4
      date: 2026-12-20
      activities: [diseño de store y reparación, implementación, tests, experimentos, documentación]
      verification:
        - campaña R0 a R7b con predicciones fijadas en un commit anterior a la medida
      known_limits:
        - el asistente escribió código sin poder compilarlo en su entorno; el autor lo compiló y probó
    - block: 5
      date: 2026-12-23
      activities: [integración de la API Python con el clúster, tests, experimentos, documentación]
      verification:
        - contraste del orden de réplicas entre Go y Python
        - 71 predicciones evaluadas en la primera medida (64 dentro, 5 fuera, 2 no evaluables)
    - block: 6
      date: 2026-12-26
      activities: [partición, duplicados y sobrecarga, corrección de defectos, pruebas públicas, documentación]
      verification:
        - control del instrumento antes de medir
        - campaña de partición, agujero negro y sobrecarga; series defectuosas conservadas
    - block: 7
      date: 2026-12-26
      activities: [informe de arquitectura, comparación Ray/nativo, README, reintento ante muerte del runner y hueco del intento perdido, con tests]
      verification:
        - nombres de los tests citados comprobados contra el repositorio
        - afirmaciones sobre el runner y los esquemas de la API contrastadas con el código
```

## Ejemplos de propuestas corregidas

| Propuesta inicial | Cómo se detectó | Corrección |
|---|---|---|
| Un solo CRC por registro del WAL | Revisión de la regla de recuperación: un bit dañado en `len` parecería una cola cortada | Dos CRC, probado volteando bits |
| Matar el grupo de procesos arrastraba al runner | Lectura del experimento P1 | `Pdeathsig` y `TestRunnerDiesWhenAgentIsKilled` |
| Autoexpiración comprobada solo al empezar cada `Tick` | Lectura del código antes de la campaña de partición | Vigilante aparte y `TestSelfLeaseExpiresWhileHeartbeatHangs` |
| Cada inferencia esperaba 5 s sin quórum | Medida A7 | Modo degradado |
| El script de partición movía los cinco nodos | Resultados incoherentes en la mayoría | Mueve solo la minoría; las series defectuosas se conservan declaradas |
