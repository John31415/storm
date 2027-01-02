# Documentación de STORM

El documento principal es el [informe de arquitectura](../report/informe.pdf).

| Carpeta o documento | Contenido |
|---|---|
| [componentes/](componentes/) | Fichas de [api](componentes/api.md), [meta](componentes/meta.md), [store](componentes/store.md) y [worker](componentes/worker.md) |
| [experimentos/](experimentos/) | Predicciones, medidas y mutantes |
| [FASE1.md](FASE1.md), [EXPERIMENTOS_FASE_1.md](EXPERIMENTOS_FASE_1.md) | La versión con Ray |
| [COMPARACION.md](COMPARACION.md) | Ray frente a la versión nativa |
| [PRUEBAS.md](PRUEBAS.md) | Qué cubre cada prueba |
| [DATASETS.md](DATASETS.md) | Cómo obtener los datos |
| [IA_USO.md](IA_USO.md) | Declaración de uso de IA |

## Referencias antiguas en el código

Algunos comentarios citan documentos que ya no se publican. Su contenido está aquí:

| Cita | Dónde quedó |
|---|---|
| `PROTOCOLO.md` | Informe, §3 y §4 |
| `RAFT.md` | Informe, §3 y [meta](componentes/meta.md) |
| `WORKERS.md` | Informe, §3, [worker](componentes/worker.md) y [predicciones](experimentos/workers-predicciones.md) (§10) |
| `STORE.md` | Informe, §3 y [store](componentes/store.md) |
| `API_REMOTA.md` | Informe, §3 y §4, y [api](componentes/api.md) |
| `PARTICION.md` | Informe, §5.4 |
| `DECISIONES.md`, `INFORME.md` | Informe, §2 y documento completo |

## Nombres de los experimentos

| Antes | Ahora |
|---|---|
| `EXPERIMENTOS_BLOQUE_2.md` | [experimentos/raft.md](experimentos/raft.md) |
| `MUTANTES_BLOQUE_2.md` | [experimentos/raft-mutantes.md](experimentos/raft-mutantes.md) |
| `EXPERIMENTOS_BLOQUE_3.md` | [experimentos/workers.md](experimentos/workers.md) |
| `EXPERIMENTOS_BLOQUE_4.md` | [experimentos/store.md](experimentos/store.md) |
| `EXPERIMENTOS_BLOQUE_5.md` | [experimentos/api.md](experimentos/api.md) |
| `EXPERIMENTOS_BLOQUE_6.md` | [experimentos/particion.md](experimentos/particion.md) |
| `EXPERIMENTOS_BLOQUE_7.md` | [experimentos/dos-fallos.md](experimentos/dos-fallos.md) |
