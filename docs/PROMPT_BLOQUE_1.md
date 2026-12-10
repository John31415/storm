BLOQUE 1 — Cimientos y frontera Python↔Go (Fase 2 del proyecto STORM)

CONTEXTO
Proyecto final de Sistemas Distribuidos (Universidad de La Habana), tema P01.
Ya existe el repo STORM en Python (Fase 1 con Ray, 284 tests, commit ad0935a).
NO se crea un repo nuevo ni se reescribe el ML: se sustituye solo la parte
distribuida que hacía Ray. Nuestras unidades de trabajo se llaman BLOQUES
(no fases). Este es el Bloque 1 de 7. El informe vence el 1 de enero de 2027.
Hay que ir rápido y dejar todo listo para la Fase 3.

ADJUNTOS: CONTEXTO_FASE2.md (manda sobre este prompt si hay dudas),
Orientacion.md, Metodologia.md, FASE1.md, GUIA_DOCKER_FASE_1.md, y los
capítulos m00-tooling, m02-ray-middleware y m05-processes-concurrency.
El código lo tienes en el repo que te iré pasando por archivos; pídeme los
que necesites con el comando exacto (cat / sed -n). Ya se inspeccionó en el
Bloque 0: interfaces, dominio, servicios, RayExecutor, training_tasks,
repositorios SQLite, ArtifactStore, JoblibModelLoader, app.py, settings.

REGLAS DURAS
- Ray prohibido. Nada de librerías que oculten operaciones distribuidas
  (Raft, etcd, BD replicadas, service discovery). Solo stdlib de Go.
- Transporte net/http + JSON. Estado de Raft en ficheros propios con WAL.
- Debe tolerar dos fallos simultáneos (procesos o nodos): 5 nodos, cada uno
  con procesos meta, store, worker (Go) y api (Python/FastAPI existente).
- Contrato v1 congelado. Mejoras permitidas: tiempos reales, campo worker,
  códigos de error normalizados.
- ML y servicios Python existentes se conservan; el worker Go lanzará
  el entrenamiento como subproceso Python.

OBJETIVO DEL BLOQUE
Dejar la frontera Python↔Go definida y probada contra un clúster simulado,
y el esqueleto Go + infraestructura de 5 nodos + inyección de fallos listos,
SIN implementar todavía Raft, store ni scheduling (bloques 2-4).

ENTREGABLES (en este orden; cada uno compila y pasa tests antes del siguiente)
1. docs/PROTOCOLO.md: endpoints api→meta, worker→meta, api/worker→store,
   formato de mensajes, identidades (job_id, attempt, node_id), códigos de
   error normalizados, tokens por rol. Partir del borrador de CONTEXTO §6.
2. Refactor Python, sin romper los 284 tests salvo los que cambian a propósito:
   a) Job: attempt, worker, error_code; start/succeed/fail con instante real;
      execution_id = job_id.
   b) JobService opción B: validar y crear; leer sin sincronizar. Retirar
      _sync/_ensure_model/_strip_ansi. Decide conmigo si hay algo que te
      haga preferir la opción A.
   c) Interfaz mínima para listar workers (sustituye a Executor).
   d) FakeCluster en memoria que implementa Remote*Repository, el store
      remoto y la lista de workers, simulando la semántica atómica de meta
      (versión de modelo + activación, CAS de job, un commit por job_id).
   e) Tests de contrato parametrizados: los test_sqlite_* corren también
      contra el FakeCluster.
   f) Settings y create_app sin Ray (composición con FakeCluster por defecto
      en tests; con clientes HTTP reales en Bloque 5).
3. Esqueleto Go (go.mod en la raíz del repo, cmd/{meta,store,worker,nodeinit},
   internal/...): config por entorno, logging JSON estructurado (node_id,
   component, job_id, attempt, term), IDs, cliente/servidor HTTP con tokens,
   /healthz en cada proceso. Los procesos arrancan y responden, sin lógica.
4. Harness determinista en Go: reloj simulable y red simulable (pérdida,
   retraso, partición entre nodos) con tests de ejemplo. Lo usarán 2-4.
5. Runner Python del worker: python -m storm.worker.run (payload por stdin,
   dataset en STORM_DATASETS_ROOT, salida: métricas JSON y modelo en un
   directorio temporal). Reutiliza training_tasks sin ArtifactStore.
6. Infra: Dockerfile multi-etapa (Go + Python), compose de 5 nodos, nodeinit
   que arranca los 4 procesos por nodo sin reinicio automático (configurable),
   límites 2 CPU / ~2,5 GB por nodo. cluster_up.sh y cluster_down.sh nuevos.
7. Scripts de fallo mapeados a IDs del curso: kill de proceso (F1), kill y
   restart (F2), nodo lento (F3), pérdida de paquetes (F4), partición (F5/F6),
   heal (F7), sobrecarga (F16). Cada script imprime qué IDs cubre.
8. docs/DECISIONES.md (requisito | Fase 1 Ray | alternativas | diseño | razón),
   ficha de defensa del bloque y RESUMEN DE ESTADO.

ANTES DE EMPEZAR confírmame, una sola vez, estos supuestos (si no respondo,
se asumen sí):
(a) JobService opción B (meta gobierna las transiciones; el modelo se crea
    en el mismo comando que marca SUCCEEDED);
(b) el api sube el dataset a store al registrarlo (RF=3);
(c) nodeinit sin reinicio automático en modo experimento.

AL FINAL: genera el prompt del Bloque 2 (Raft propio + máquina de estados de
metadatos) con resumen de estado, decisiones, deudas y la lista exacta de
archivos a adjuntar. Trabaja con entregas pequeñas y verificables.