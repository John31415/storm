# Declaración de uso de IA (acumulada por bloques)

Cada bloque añade una entrada. La responsabilidad de entender, probar, explicar y modificar lo entregado es del estudiante.

```yaml
ai_use:
  used: true
  tools:
    - Claude Sonnet 5.5 (asistente conversacional, sin modo agente)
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
```
