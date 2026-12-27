# STORM — Comparación Ray / nativo

Solo cifras ya medidas. Fase 1: Ray 2.52.0 (`docs/EXPERIMENTOS_FASE_1.md`). Nativo: Bloques 2 a 6. Un solo host en ambos casos.

**Las dos campañas no se diseñaron para compararse.** Cambian el número de nodos, los slots, los límites de memoria, la forma de matar y el reloj de medida. Las diferencias de comportamiento son comparables; las de tiempo son orientativas.

## 1. Configuración

| | Ray | Nativo |
|---|---|---|
| Contenedores | head, 2 workers y api | 5 nodos iguales |
| Workers | 2 de 2 CPU y 3 GB; 4 tareas a la vez | 5 de 2 CPU y 2,5 GB (compartidos con `meta`, `store`, `api`); 5 jobs a la vez |
| Estado | SQLite en la API y memoria | 5 réplicas Raft |
| Artefactos | Filesystem del host | 3 copias en `store` |
| Dependencias de coordinación | Ray | Ninguna: Go con biblioteca estándar |

## 2. Comportamiento ante fallos

| Escenario | Ray | Nativo |
|---|---|---|
| Muere el worker durante un `mlp` | La tarea falla en 0,16 s y el cliente lo ve a los 0,4 s. Job `FAILED`, sin reintento (E1) | `attempt 2` a los 6,26–6,38 s; job `SUCCEEDED` con un modelo (P1, n = 5). Ray mató el contenedor; aquí, el proceso |
| Membresía tras morir un nodo | `DEAD` a los 29,4 s | Lease de 7 s |
| La API cae con un job en curso | La tarea muere a los 0,19 s y el job se pierde (E2) | El job no depende del `api`: 0 jobs sin terminar (A1) |
| La API cae con el job terminado y sin consultar | Resultado perdido y artefacto huérfano (E2b) | El worker confirma por `commit`; no existe ese estado |
| Cae el coordinador | No se probó la caída del head | Elección en 0,64–0,66 s de mediana |
| Dos fallos a la vez | No implementado | 0 operaciones fallidas en D1–D4, con un cliente que conmuta |
| Partición | No se probó | La mayoría opera y la minoría responde 503 |

## 3. Rendimiento

| Medida | Ray | Nativo |
|---|---|---|
| Lote de 8 `tfidf_logreg` | 78,2 s, reparto 4–4 (E3, una ejecución) | 73,8 s, reparto {1,2,2,2,1} (P4) |
| Job aislado `tfidf_logreg` | 29,2 s de media (E0, n = 3) | No medido en las mismas condiciones |
| Inferencia p50 / p95 | No medido | 22,8 / 29,1 ms |
| `GET /jobs/{id}` p50 / p95 | No medido | 7,4 / 8,6 ms |
| p99, arranque, consumo de CPU y memoria | No medido | No medido |

El lote no muestra que el nativo sea más rápido: tiene un slot más y limita BLAS a un hilo.

## 4. Lo que cuesta y lo que se gana

**Gana el nativo:** el estado sobrevive a la caída de cualquier par de procesos o nodos, los jobs se reintentan, los artefactos se replican y verifican, los tiempos de inicio y fin son reales y no hay SPOF en el servidor.

**Gana Ray:**

- Detecta el fallo de una tarea en 0,16 s; el nativo tarda unos 6 a 7 s porque solo tiene timeouts.
- Ofrece tareas y actores generales, recursos lógicos y dashboard. STORM no los reconstruye porque este problema no los necesita.
- Mucho menos código propio y menos que operar.

**Coste del nativo:** 3× de espacio por blob, toda escritura exige quórum, el failover entre `api` pasa al cliente y la depuración se hace sobre logs JSON, sin dashboard. Un hueco conocido: el agente no registra el código con el que da un job por fallido.

## 5. Complejidad

| | Ray (Fase 1) | Nativo |
|---|---|---|
| Líneas de Go de producción (sin arnés de simulación) | 0 | ≈ 8.300, de ellas `meta` ≈ 3.000 y Raft ≈ 1.700 |
| Líneas de Python en `src` | ≈ 3.000 (commit `ad0935a`) | ≈ 4.800, con ML y código que solo usan los tests |
| Tests | 284 | 497 de Python, más los de Go |

Las líneas de Python se contaron igual en las dos versiones (todos los `.py` de `src`, con comentarios y líneas en blanco). Retirar Ray costó unas 1.800 líneas más de Python y unas 8.300 de Go.
