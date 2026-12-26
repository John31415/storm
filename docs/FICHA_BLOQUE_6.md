# STORM — Ficha de defensa del Bloque 6 (partición, duplicados y sobrecarga)

## 1. Invariantes

| # | Invariante | Dónde vive | Cómo se falsaría | Evidencia |
|---|---|---|---|---|
| P1 | La minoría no confirma escrituras | quórum de Raft | un id de la minoría en el estado tras el heal | N1.4, N2.4 = 0 |
| P2 | Un modelo por job | `commit` con fencing `(attempt, incarnation)` | dos modelos para un job | N1.9, N3.4, BH.4 |
| P3 | El runner aislado muere antes de la reasignación | `armLeaseLocked` (`self` 5 s < `lease` 7 s) | `job_assigned` del attempt 2 antes de `self_lease_expired` | N1.8, BH.3; `TestSelfLeaseExpiresWhileHeartbeatHangs` |
| P4 | Todo blob tiene una copia en la mayoría (partiendo de 3 sanas) | RF=3, minoría ≤ 2 | un `get` falla en la mayoría | por construcción; N1.7 comprueba la reparación |
| P5 | No se borra una copia registrada | `PlanOrphans` | `orphan_deleted` de clave registrada | H.9 = 0 |
| P6 | La vista vieja servida tiene ≤ 30 s | `DeploymentService._current` | 200 pasado el plazo | N1.5, N1.6 |
| P7 | Tras el heal converge sin intervención | Raft, agente, reparador | criterio de §4 de `PARTICION.md` sin cumplirse | H.1, H.2, H.8 |
| P8 | Sin quórum, `meta` no retiene más de 16 hilos en espera | `MetaClient._waiters` | una petición 17 que duerme | `test_meta_client_waiters.py`; `P2.*` |

## 2. Predicción ante cada fallo

| Fallo | Qué pasa |
|---|---|
| Partición, líder en la mayoría | La mayoría sigue. La minoría: 503 a los 5 s; inferencia con vista vieja hasta 30 s. Los jobs de la minoría se reasignan |
| Partición, líder en la minoría | El aislado abdica (CheckQuorum); la mayoría elige. 0 fallos para sus clientes |
| Heal | Los nodos aislados vuelven con mandatos altos y puede haber una elección (< 1 s medio). La primera inferencia en la ex minoría da 503 (H6-7) |
| Cliente apuntando a la minoría | Sin conmutación ante 503 se queda sin servicio |
| Agujero negro sobre un worker | Se autoexpira a ≈ 5 s del último ack; `attempt 2` ≈ 2 s después |
| `meta` sin quórum con carga (fuera de nivel 2) | 16 peticiones esperan 5 s; el resto, 503 inmediato; inferencia cacheada normal ≤ 30 s |
| Inundación de `POST /jobs` | 503 `submission_failed` (`queue_full`); lo admitido termina |

## 3. Preguntas previsibles

- **¿Por qué no Pre-Vote?** Criterio fijado antes: media > 1200 ms. Salió 694. Coste que se acepta: un nodo con conectividad parcial puede deponer al líder.
- **¿Por qué un límite de espera y no un cortacircuitos?** El cortacircuitos no se abre hasta el primer plazo de 5 s, justo cuando ya se ha agotado el pool.
- **¿Qué predicciones fallaron?** `N2.3` (mal formulada) y `C7.2` (puente transitorio del instrumento).
- **¿Qué error propio invalidó una serie?** El script de partición movía los cinco nodos. El control C6 solo miraba el estado estable.
- **Modificar en vivo:** `STORM_API_META_MAX_WAITERS=1000` en `cluster_env.sh` reproduce el problema de `S2`.
- **¿Qué no está probado?** F3, F4 parcial, F8/F9 de red, arranque en frío, `pull` colgado, partición unidireccional.
