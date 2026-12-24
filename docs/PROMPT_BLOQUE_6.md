BLOQUE 6 — Dos fallos, partición, duplicados y sobrecarga (Fase 2 del proyecto STORM)

CONTEXTO
Proyecto final de Sistemas Distribuidos (Universidad de La Habana), tema P01. Repo STORM en Python (Fase 1 con Ray); la Fase 2 sustituye solo la parte distribuida por Go nativo. Nuestras unidades son BLOQUES (no fases).
Este es el Bloque 6 de 7. Límite: 28 de diciembre de 2026. Informe de arquitectura: 1 de enero de 2027. Bloques 1 a 5 CERRADOS. Rama `native-go-runtime`.
Estado: la API de Python ya usa el clúster real (`meta` Raft de 5, `store` RF=3, `worker`, `api` sin estado) y sobrevive a 4 pares de fallos con 0 operaciones fallidas y 0 violaciones de «exactamente una vez» (B5, `docs/EXPERIMENTOS_BLOQUE_5.md`).
Prohibido docker compose: `scripts/cluster_up.sh` (docker run). **El código Python va dentro de la imagen: tras tocar Go o Python, `bash scripts/build_image.sh` y `bash scripts/cluster_fresh.sh`** (en B5 un parche corrió dos veces sin la imagen reconstruida).

ADJUNTOS
Ya están en el proyecto (no los adjunto): CONTEXTO_FASE2.md, DECISIONES.md, PROTOCOLO.md (§11, §12 y §13 = enmiendas de B3, B4 y B5), Orientacion.md, Metodologia.md. CONTEXTO_FASE2.md manda sobre este prompt; avísame de contradicciones.
En este chat: docs/API_REMOTA.md, docs/STORE.md, docs/WORKERS.md, docs/RESUMEN_BLOQUE_5.md, docs/FICHA_BLOQUE_5.md, docs/EXPERIMENTOS_BLOQUE_4.md, docs/EXPERIMENTOS_BLOQUE_5.md, bloque6_codigo.tar.gz (lo genera `bash scripts/bundle_bloque_6.sh`),
las conferencias m07 y m12 **y el capítulo 9 (Replicación y consistencia)**, que sigue sin estar subido y es necesario para razonar la partición. No les atribuyas decisiones que no estén en ellas.
Además, para retirar el código muerto de Go, pégame la salida de: `cat internal/worker/local.go` y `cat internal/worker/io_test.go` y `git --no-pager grep -n 'worker\.\(Artifact\|DatasetRef\|ArtifactSink\|DatasetSource\)' -- '*.go' | head -30`.
Si necesitas FASE1.md, RAFT.md o el código de un fichero concreto, pídemelo con el comando exacto.

REGLAS DURAS
Ray prohibido. Go solo stdlib; net/http + JSON; ninguna librería que oculte una operación distribuida (tampoco balanceadores ni proxies de red que decidan por nosotros). En Python, el cliente HTTP es la stdlib (`httpx` no está en la imagen).
Tolerar DOS fallos simultáneos (5 nodos). Contrato v1 y PROTOCOLO congelados salvo cambio justificado por escrito (las extensiones de B5 son aditivas).

OBJETIVO
Lo que la campaña común de la Fase 3 exige y B1–B5 no cubrieron, con evidencia y predicciones escritas ANTES:
1. **Retirada del código muerto de Go:** `LocalSink`/`LocalDatasets` (`internal/worker/local.go`, `io_test.go`), `internal/proto` (150 + 74 líneas, sin importadores: eliminarlo) y `scripts/huerfanos.py`. Con `go build ./... && go test -count=1 ./...` en verde.
2. **Partición y heal (F5, F6, F7)** con la API en marcha: qué hacen el `api`, `meta`, `store` y `worker` de cada lado; CP en `meta` (la minoría responde `cluster_unavailable` o vista vieja ≤ 30 s); la minoría no puede subir artefactos ni datasets (<3 `store`);
   tras reparar, qué se reconcilia (réplicas, huérfanos, excedentes). Decidir **Pre-Vote** con la medida (criterio de B2: hueco medio al reparar > 1,2 s) y **snapshots** si el log lo exige.
3. **F3 (nodo lento) y F4 (pérdida de paquetes)** sobre `api`, `meta`, `store` y `worker`. Los scripts existentes actúan sobre el tráfico que SALE de `eth0`: declara ese límite.
4. **F8/F9 a nivel de red:** respuesta perdida real (no solo el cliente que abandona la conexión, como en B5) y entrega duplicada.
5. **Sobrecarga (F16) y amplificación de reintentos (F17):** inundar `POST /jobs` y las lecturas, `queue_full`, el modo rápido del reparador bajo F16 y la tormenta de reintentos entre `MetaClient`, el cliente y el `api`.
   Decidir si hace falta un **cortacircuitos global** en `MetaClient` (hoy una lectura sin caché espera 5 s con `meta` sin quórum y solo el puntero activo tiene modo degradado).
6. **Ventana de arranque en frío** de un `api` recién arrancado (hasta que acaba la precarga de ML): medirla; y **diagnosticar Pd.5** (jobs de 4,6 s frente a ≈ 10 s) y **Pd.6** (reparación en 11 s frente a 6,5–8,5 s en B4). El arnés ya guarda worker y tiempos por job.
7. **Tests públicos deterministas** (Metodologia: «pruebas deterministas públicas transparentes»): un conjunto legible y ejecutable con un comando, sin Docker, que cubra la campaña mínima común sobre `simnet`/servidores falsos.
8. Cierre: filas de DECISIONES, ficha de defensa, RESUMEN, CONTEXTO actualizado y prompt del Bloque 7.

ENTREGABLES (en este orden, cada uno con tests antes de avanzar)
1. Retirada del código muerto de Go y `huerfanos.py` (parche + comandos para compilar).
2. docs/PARTICION.md ANTES del código: qué hace cada componente en cada lado de F5/F6, qué se reconcilia en F7, invariantes y qué test los falsaría. Distingue hecho, decisión, suposición.
3. Predicciones escritas, **commiteadas aparte** y codificadas en el arnés (`PRED`) con un test que las contraste con el documento (patrón de B5).
4. Arnés de F3/F4/F5/F6/F7/F16/F17 sobre el clúster real (`scripts/experiments/`, `scripts/faults/`) con control positivo del instrumento antes de medir.
5. Ejecución de la campaña; predicciones falladas y no evaluables declaradas; cambios de diseño posteriores a la medida declarados y re-medidos.
6. Tests públicos deterministas.
7. Cierre.

PRIMERO, COMPRUEBA ESTO
- `uv run pytest -q 2>&1 | tail -3` (debe dar 462) y `go build ./... && go test -count=1 ./...`.
- `git status` limpio salvo lo que tú decidas; el árbol es el del cierre del Bloque 5.
- Que `bash scripts/build_image.sh && bash scripts/cluster_fresh.sh && python3 scripts/smoke_api.py` da 13/13 (humo del contrato v1 sobre el clúster real).

LECCIONES DE LOS BLOQUES 2 A 5 (aplícalas)
- Mide el instrumento antes de culpar al sistema; toma el instante de un fallo de proceso dentro del contenedor; un contador que solo ve ceros necesita control positivo (`control` de B5).
- Escribe las predicciones antes de ejecutar, **commitéalas solas** y no las ajustes; las no evaluables se declaran; un cambio de diseño posterior a la medida se declara y se re-mide (B4 R1/R2; B5 precarga y modo degradado).
- Cuenta el trabajo acumulado del propio arnés (backlog) y espera a drenar antes de cada escenario. Lee el registro de réplicas **justo antes** de inyectar un fallo: el reparador lo mueve (B5 A3).
- Una mediana sobre pocas muestras oculta la cola: imprime la distribución (B5 A7: 13 muestras = 8 rápidas + 5 de 5 s).
- Mutación: cada test que protege una garantía se comprueba rompiendo la garantía a propósito; un test que se cuelga al mutar también debe fallar rápido.
- Reconstruye la imagen tras tocar Go **o Python** (`bash scripts/build_image.sh`) y parte de un clúster limpio (`bash scripts/cluster_fresh.sh`).
- No pegues JSON enormes ni heredocs largos; guarda scripts como archivos. Los parches se entregan como `.patch` generados con `git format-patch` y verificados con `git apply --check` sobre el estado anterior.
- Antes de borrar código «muerto», comprueba qué tests lo cubren: en B5 tres algoritmos solo se probaban a través de `training_tasks`.

CÓMO TRABAJAR
Español, directo y técnico. Entregas pequeñas y verificables. No inventes el contenido del repo: pídemelo con el comando exacto (usa `git --no-pager grep`). Cada garantía indica dónde se implementa, qué invariante la sostiene y cómo se falsaría.
Distingue hecho verificado, decisión y suposición. **El sandbox no tiene Docker ni Go (compilo y pruebo yo); para Python puedes ejecutar pytest con `uv sync` si hay red: dilo si no.** Commits pequeños con mensajes en inglés.
