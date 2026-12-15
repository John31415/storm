# STORM — Resumen de estado, cierre del Bloque 2 (15 dic 2026)

## Hecho (verificado)
- `internal/raft`: núcleo Raft dirigido por eventos (elección, replicación, no-op del líder, ReadIndex, CheckQuorum, membresía estática), WAL propio, transporte `simnet` y `net/http` con token de rol `node`. Tests de propiedades con semillas fijas y 9 + WAL mutantes manuales (`docs/MUTANTES_BLOQUE_2.md`).
- `internal/meta`: máquina de estados determinista (CreateDataset, CreateJob idempotente por `job_id`, Assign, Started, Commit con modelo en un solo comando, Fail, SetActive), `CheckInvariants` tras cada comando; port de `test_fake_cluster.py` y 4 tests de contrato nuevos (`contract_test.go`).
- `cmd/meta`: rutas de PROTOCOLO §4, 503 `not_leader` con pista, 503 `no_quorum`, lecturas linealizables, auth por rol, `GET /v1/status` (diagnóstico).
- Clúster de 5 nodos con `docker run` (sin compose). `go test -race -short -count=1 ./...` verde (15 dic).
- Campaña en el clúster real (Docker): M0–M5 en `docs/EXPERIMENTOS_BLOQUE_2.md`. **Safety:** «exactamente una vez» OK en todas las pruebas con dos fallos simultáneos, F5 y F6; 0 acks de la minoría en F6 (10/10).

## Decisiones
Ver `docs/DECISIONES.md` (sección «Actualización del Bloque 2»): Raft propio, temporizadores medidos, CP, ReadIndex, WAL, snapshots recortados, Pre-Vote diferido, orquestación sin compose, eventos de voto.

## Predicciones falladas o no evaluables (honestas)
- Serie original sesgada por el instrumento (+0,26 s de `docker exec`); la corregida la sustituye como control.
- Corregida: p95 de F1 en la tanda 1 (1,45 s); «una sola elección» 75 % en la tanda 1 (92 % en la 2); mediana de abdicación (0,54 frente a 0,75, pesimismo); mandato de formación 3 frente a «1 ó 2».
- F6: P1 y P3 **no evaluables** (trigger tras el corte); P6 contaminada por el script de heal (3,6 s).

## Deudas
1. Snapshots/InstallSnapshot (log sin compactar).
2. Pre-Vote diferido (O1).
3. F6 sin trigger previo al corte: repetir en el Bloque 6 con el trigger en el primer `disconnect` si hace falta.
4. Transporte HTTP de Raft sin mutantes.
5. `apagon_escrituras_s` descartada; limpiar del arnés.
6. `puesta_al_dia_tras_reparar_s` casi siempre `null` en F5/F6: no usar.
7. Campaña con n = 5–12; un solo host.
8. Pendientes de B1 que siguen: `Remote*Repository` y `RemoteArtifactStore` (B5), `store` (B4), agente `worker` (B3), lecturas para inferencia (B5), preguntas al profesor.
9. `GUIA_DOCKER_FASE_1.md` solo vale en `ray-prototype` (nota añadida).

## Archivos tocados
`internal/raft/*`, `internal/meta/*`, `cmd/meta/*`, `scripts/cluster_{env,up,down}.sh`, `scripts/faults/{lib,status,f5_partition,f6_partition,f7_heal}.sh`, `scripts/experiments/meta_experiments.py`, `scripts/bundle_bloque_2.sh`; `docker-compose.yml` y `scripts/patch_compose_meta.py` eliminados; `docs/{RAFT,EXPERIMENTOS_BLOQUE_2,MUTANTES_BLOQUE_2,DECISIONES,CONTEXTO_FASE2,GUIA_DOCKER_FASE_1}.md`.
