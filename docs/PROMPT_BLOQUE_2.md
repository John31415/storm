BLOQUE 2 — `meta`: Raft propio y máquina de estados de metadatos (Fase 2 del proyecto STORM)

CONTEXTO
Proyecto final de Sistemas Distribuidos (Universidad de La Habana), tema P01. El repo STORM existe en
Python (Fase 1 con Ray). La Fase 2 sustituye solo la parte distribuida por una implementación nativa en
Go; el ML y la API Python se conservan. Nuestras unidades de trabajo son BLOQUES (no fases). Este es el
Bloque 2 de 7. Límite: **16 de diciembre de 2026**. El informe de arquitectura vence el 1 de enero de 2027.
El Bloque 1 está CERRADO (11 dic). Trabajo en la rama `native-go-runtime`; la Fase 1 vive en `ray-prototype`.

ADJUNTOS (en este orden)
1. CONTEXTO_FASE2.md (manda sobre este prompt si hay contradicción; avísame), Orientacion.md, Metodologia.md.
2. docs/PROTOCOLO.md, docs/DECISIONES.md, docs/RESUMEN_BLOQUE_1.md, docs/FICHA_BLOQUE_1.md.
3. `bloque2_codigo.txt`, generado con `bash scripts/bundle_bloque_2.sh` (Go: clock, simnet, proto, config,
   httpx, service, logx, ids, nodeinit/layout, cmd/meta; Python: FakeCluster y sus tests, dominio e interfaces).
4. Las conferencias m09, m06 y m08 (HTML). Basa el diseño en ellas y no les atribuyas decisiones que no estén.

REGLAS DURAS
- Ray prohibido. Prohibida cualquier librería, framework o servicio que oculte una operación distribuida
  (Raft, etcd, bases replicadas, service discovery). Go: solo stdlib. Transporte `net/http` + JSON.
- El estado de Raft vive en ficheros propios con WAL (sin bbolt, SQLite ni equivalentes).
- El sistema debe tolerar DOS fallos simultáneos (procesos o nodos): 5 nodos, quórum 3.
- El contrato observable v1 y `docs/PROTOCOLO.md` están congelados salvo cambio justificado por escrito.
- La lógica no llama a `time.Now()` ni crea goroutines libres: todo el tiempo pasa por `clock.Clock` y el
  núcleo Raft se mueve por mensajes y temporizadores, para que `simnet` + `clock.Manual` lo hagan reproducible.
- Si dudas de una dependencia, dilo; no la uses por defecto.

OBJETIVO DEL BLOQUE
Un grupo Raft de 5 réplicas `meta` que replique un log persistente y una máquina de estados determinista con
datasets, jobs y modelos, con la misma semántica que `FakeCluster`, probado primero sobre la red simulada y
después sobre los 5 contenedores reales. Workers, leases y `store` NO entran (Bloques 3 y 4), pero la
máquina de estados debe dejarles sitio.

ENTREGABLES (en este orden; cada uno compila y pasa tests antes del siguiente)
1. docs/RAFT.md — diseño ANTES del código: timeout de elección aleatorizado e intervalo de latido con su
   justificación numérica; qué se persiste y por qué se hace `fsync` antes de responder; formato del WAL
   (longitud + CRC, truncado de una cola dañada); no-op del líder al empezar un mandato; lecturas
   linealizables; deduplicación de clientes por `job_id`; membresía estática; los cinco invariantes de Raft
   y, para cada uno, qué test lo comprueba o lo falsaría. Decide conmigo lo que se abra.
2. internal/raft — núcleo dirigido por eventos con interfaces `Transport`, `Storage` y `clock.Clock`.
   Implementación de Transport sobre `simnet` (tests) y sobre `net/http` (real, tokens de rol `node`).
3. Almacenamiento WAL en ficheros propios, con tests de recuperación: reabrir, cola truncada a mitad de
   registro, cola corrupta, `votedFor` y `currentTerm` persistidos.
4. Tests de propiedades sobre `simnet` con semillas fijas: a lo sumo un líder por mandato; progreso con
   mayoría; un líder aislado no confirma; reparación de logs divergentes tras `Heal`; pérdida y duplicados;
   reinicio de réplicas (reabrir el WAL).
5. internal/meta — comandos y máquina de estados determinista: CreateDataset, CreateJob (idempotente por
   `job_id`: mismo id y cuerpo ⇒ el mismo job; cuerpo distinto ⇒ `job_id_conflict`), ReportStarted,
   Commit (job SUCCEEDED + modelo creado, UN solo comando), Fail, SetActive. **Traslada a tests Go los
   escenarios de `tests/unit/test_fake_cluster.py` y de los tests de contrato de repositorios.**
6. cmd/meta — rutas de PROTOCOLO §4 (datasets, jobs, models, activate); 503 `not_leader` con pista de líder;
   503 `no_quorum`; lecturas linealizables; autenticación por rol; arranque con `STORM_META_PEERS`.
7. Prueba en el clúster real: los 5 `meta` forman el grupo; F1 sobre el líder (mide el tiempo hasta un nuevo
   líder usando `TRIGGER epoch_ms` y los logs con `term`); F5 y F6 con `scripts/faults/`; dos fallos a la vez.
8. (RECORTABLE si hay riesgo de plazo) Snapshots e InstallSnapshot. El estado es pequeño y los experimentos
   son cortos; recortarlo es aceptable si lo declaras en DECISIONES.md. La elección, la replicación, el WAL y
   la recuperación NO se recortan.
9. Cierre: filas de DECISIONES.md, ficha de defensa, RESUMEN DE ESTADO, CONTEXTO_FASE2.md actualizado y el
   prompt del Bloque 3.

ANTES DE EMPEZAR confírmame, una sola vez, estos supuestos (si no respondo, se asumen sí):
(a) lecturas linealizables con ReadIndex (el líder confirma su liderazgo con una ronda de latidos);
(b) `fsync` del WAL antes de confirmar cada lote de entradas;
(c) en una partición se elige CP: la mayoría sigue, la minoría rechaza escrituras con `no_quorum`;
(d) el núcleo Raft usa un único bucle por réplica movido por mensajes y temporizadores del reloj inyectado.

ESTADO HEREDADO (resumen; el detalle está en RESUMEN_BLOQUE_1.md)
- Hecho y probado: `clock` (real y manual), `simnet` (pérdida, retraso, duplicados, partición simétrica o
  asimétrica, nodos caídos, traza con semilla), `proto`, `httpx` (roles, request id, cliente con timeout
  explícito), `config`, `logx` (JSON con `term`), `service` (`/healthz`), `nodeinit`, imagen y compose de 5
  nodos, scripts de fallo F1, F2, F3, F4, F5, F6, F7 y F16. 63 tests Go y 316 tests Python.
- `meta` hoy solo responde `/healthz`. La API corre con `STORM_API_BACKEND=fake` hasta el Bloque 5.
- Deudas que tocan este bloque: D2 (`POST /jobs` idempotente por `job_id` en el simulador y en Go) y D8
  (timeouts de elección y latido sin fijar).

RIESGOS QUE DEBES VIGILAR
- Es el bloque más difícil y dura 3 días. Escribe los tests con `simnet` ANTES que la lógica.
- Un `fsync` por entrada puede hacer lentos los tests reales: mídelo y justifica cualquier lote.
- Las pruebas con varios hilos solo garantizan ausencia de carreras; el orden reproducible exige un hilo.

CÓMO TRABAJAR
Español, directo y técnico. Entregas pequeñas y verificables: que compile y los tests pasen antes de avanzar.
No inventes el contenido del repo: pídeme los archivos con el comando exacto. Cada afirmación sobre garantías
indica dónde se implementa, qué invariante la sostiene y cómo se probaría o falsaría. Distingue hecho
verificado, decisión y suposición. Dime los comandos de git con mensajes en inglés y commits pequeños;
cuenta con que NO puedes ejecutar Docker ni mi red: lo que no verifiques en el sandbox, dilo.

AL FINAL
Ficha de defensa, RESUMEN DE ESTADO, CONTEXTO_FASE2.md actualizado, DECISIONES.md ampliado, la entrada del
Bloque 2 en IA_USO.md y el prompt del Bloque 3 con la lista exacta de archivos a adjuntar.
