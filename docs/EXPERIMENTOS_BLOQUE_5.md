# STORM — Experimentos del Bloque 5 (API sobre el clúster real): predicciones

**Estado: PREDICCIONES FIJADAS ANTES DE MEDIR.** Este fichero se commitea antes de ejecutar
`scripts/experiments/api_experiments.py`. Los rangos están codificados en el arnés (`PRED`) y
**no se ajustan** tras ver los datos. Lo que no se cumpla se declara como predicción fallada;
un cambio de diseño posterior a la medida se declara y se re-mide (como R1/R2 del Bloque 4).
Las columnas «observado» se rellenan al final, en este mismo documento.

Etiquetas: **[Hecho]** medido en bloques anteriores; **[Suposición]** sin medir; **[Instrumento]** sobre el arnés.

## 0. Qué se afirma y con qué evidencia previa

| Afirmación (garantía) | Dónde vive | Evidencia previa |
|---|---|---|
| Con 2 fallos simultáneos la API sigue sirviendo el contrato v1 | `MetaClient` (líder y reintento), `ReplicaClient` (RF=3, cualquier réplica), `DeploymentService` | 447 tests con `meta`/`store` falsos; humo 13/13 en clúster real |
| Elección de `meta`: mediana 0,64–0,66 s; peor hueco ≈ 2,2 s | Raft (B2/B3) | **[Hecho]** B2, B3 |
| Reparación de réplicas tras 2 `store` o 2 nodos caídos: 6,5–8,5 s | reparador del líder (B4) | **[Hecho]** B4 R2–R4 |
| Un reintento tras respuesta perdida no duplica un job | `Idempotency-Key` → `job_id` determinista + `create_job` idempotente | tests (A1) |
| La obsolescencia del puntero «modelo activo» está acotada por el TTL | `DeploymentService._current` | tests con reloj inyectado |

**Contrato del cliente (importante para leer los resultados).** La API pública v1 tiene una sola URL; no hay
failover en el servidor. El «cliente» del arnés (`Failover`) prueba el siguiente nodo **solo ante error de
conexión** (puerto cerrado, DNS, timeout) y **no** reintenta un `5xx`: un 503 declarado por la API cuenta como
fallo visible. Plazo por intento 10 s, plazo global por operación 20 s.

## 1. Escenarios y predicciones

Notación: `p50`/`p95` por rango más cercano (igual que `_summary`). Todos los tiempos en la ventana indicada.
Carga común (A1, A2, A4): lecturas a 5 Hz (`GET /jobs`, `/models`, `/workers`, `/jobs/{id}`) y un `POST /jobs`
con `Idempotency-Key` cada 5 s sobre `auto-mpg` (`linear_regression`, ≈ 10 s por job; con 5 workers de 1 ranura la
utilización es ≈ 40 %, por debajo de `max_queue`).

### A0 — F0 línea base

| ID | Predicción | Razón |
|---|---|---|
| P0.1 | 3 ejecuciones de `smoke_api.py`: 39/39 comprobaciones | ya dio 13/13 |
| P0.2 | `GET /healthz` p50 ∈ [0,5 ; 10] ms | suelo del instrumento (sin `meta`) |
| P0.3 | `GET /jobs/{id}` p50 ∈ [4 ; 60] ms | una lectura ReadIndex; **[Suposición]** cuesta ≤ 1 latido (100 ms) |
| P0.4 | `GET /jobs/{id}` p95 ≤ 150 ms | idem |
| P0.5 | inferencia válida p50 ∈ [3 ; 40] ms | con TTL 1 s casi nunca consulta a `meta` |
| P0.6 | inferencia válida p95 ≤ 120 ms | una lectura por segundo como máximo |

### A1 — F1: caída del proceso `api` (n1) con cliente de lista de endpoints

Carga común arrancando en n1. `kill -9` de `n1:api` a los 5 s; revivir a los 20 s; fin a los 30 s.

| ID | Predicción | Razón |
|---|---|---|
| P1.1 | 0 operaciones fallidas visibles al cliente | puerto cerrado ⇒ error inmediato ⇒ siguiente nodo; el estado está en `meta` |
| P1.2 | duración de los intentos con error de conexión: p95 < 100 ms | un puerto cerrado rechaza al instante |
| P1.3 | exactamente una vez: 0 perdidos y 0 fantasmas | id determinista por clave |
| P1.4 | 0 jobs aceptados sin `SUCCEEDED` a los 90 s de parar la carga | el `api` no interviene en el entrenamiento |
| P1.5 | `api` de n1 sano tras revivir: ∈ [2 ; 20] s | arranque de uvicorn + `nodeinit`; **[Suposición]** |
| P1.6 | `X-Storm-Stats-Missing` consultado en n2 durante la caída == `n1` | el par no responde |
| P1.7 | latencia máxima de una operación en la ventana de caída ≤ 1000 ms | un intento rechazado + uno aceptado |

### A2 — F15/F1: caída del líder de `meta` bajo carga

Carga común arrancando en un nodo que no es el del líder. `kill -9` del proceso `meta` del líder a los 5 s;
revivir a los 20 s; fin a los 30 s.

| ID | Predicción | Razón |
|---|---|---|
| P2.1 | 0 operaciones fallidas | el cliente de `meta` reintenta dentro del plazo de 5 s |
| P2.2 | latencia máxima en [kill, kill+10 s] ∈ [300 ; 3000] ms | elección: mediana 0,65 s, peor hueco ≈ 2,2 s **[Hecho]** + pausa 0,2 s |
| P2.3 | 0 operaciones con latencia > 5000 ms | el plazo del cliente es 5 s |
| P2.4 | exactamente una vez: 0 perdidos, 0 fantasmas | idempotencia |
| P2.5 | 0 jobs sin `SUCCEEDED` a los 90 s | B3-P8: una elección no expira workers |
| P2.6 | el `meta` revivido vuelve como seguidor en ∈ [1 ; 15] s | B2: 0,01–0,6 s de puesta al día + arranque |

### A3 — F1×2 (`store`): despliegue e inferencia con 2 de las 3 réplicas caídas

Un modelo con réplicas R. Referencia: predicción obtenida en un nodo `y` con todo vivo. Se matan los `store` de
2 réplicas de R; en un nodo `x ∉ R` con la caché vacía se hace `deploy` e inferencia.

| ID | Predicción | Razón |
|---|---|---|
| P3.1 | `deploy` → 200 | queda 1 réplica; las registradas se prueban primero |
| P3.2 | latencia del `deploy` ∈ [30 ; 3000] ms | 2 rechazos inmediatos + descarga pequeña |
| P3.3 | la predicción es idéntica a la de referencia (valor 1) | contenido inmutable y verificado |
| P3.4 | el SHA-256 del fichero en la caché de `x` == checksum registrado (valor 1) | A2 |
| P3.5 | con las 3 réplicas de OTRO modelo caídas (fuera de nivel 2): `deploy` → 503 `model_artifact_unavailable` | no hay copia |
| P3.6 | tras P3.5 el modelo activo no cambió (valor 1) | A3: se carga antes de activar |

### A4 — doble fallo con la API en marcha (carga común + un ciclo completo durante el fallo)

Ciclo: registrar dataset → job (con clave) → esperar `SUCCEEDED` → `deploy` → inferencia válida. Se lanza 3 s
después del fallo. Pares representativos (el resto de pares de cada clase se comporta igual por simetría de nodos):

| Clase | Par inyectado |
|---|---|
| D1 (`meta`,`meta`) | procesos `meta` del líder y de un seguidor |
| D2 (`store`,`store`) | procesos `store` de n2 y n3 |
| D3 (nodo,nodo) | `docker kill` de n4 y n5 (arrastra `meta`, `store`, `worker`, `api`) |
| D4 (`api`,`meta`) | proceso `api` de n1 y proceso `meta` del líder (si el líder está en n1, `api` de n2) |

| ID | Predicción (para cada D1–D4) | Razón |
|---|---|---|
| Pd.1 | 0 operaciones fallidas de la carga | quórum 3/5 en `meta`; el cliente salta nodos caídos |
| Pd.2 | latencia máxima en [fallo, fallo+10 s] ≤ 3500 ms | elección + failover |
| Pd.3 | exactamente una vez: 0 perdidos, 0 fantasmas | idempotencia |
| Pd.4 | el ciclo completo termina bien (valor 1) | RF=3 cabe en 3 `store` vivos **[Hecho]** B4 R2 |
| Pd.5 | `SUCCEEDED` del job del ciclo en ∈ [8 ; 60] s | ≈ 10 s normal; +7 s de lease si su worker cae |
| Pd.6 | (D2, D3) el registro vuelve a 3 réplicas ⊆ vivos en ∈ [5 ; 15] s desde el fallo | **[Hecho]** B4: 6,5–8,5 s + granularidad del sondeo |
| Pd.7 | (D2, D3) las réplicas del dataset del ciclo ⊆ `store` vivos (valor 1) | el cliente salta los caídos |
| Pd.8 | `X-Storm-Stats-Missing` == conjunto exacto de `api` inalcanzables (D1: ninguno; D2: ninguno; D3: `n4,n5`; D4: el nodo del `api` caído) (valor 1) | sin falsos positivos |

### A5 — F8/F9: respuesta perdida y duplicados

| ID | Predicción | Razón |
|---|---|---|
| P5.1 | F8 con clave: 8 ensayos (el cliente abandona a los 20 ms y reintenta con la misma clave 1 s después) → 8/8 con exactamente 1 job | id determinista |
| P5.2 | F8 control sin clave: 4 ensayos → 4/4 producen 2 jobs | at-least-once **declarado**; el instrumento debe verlo |
| P5.3 | F9: 10 POST concurrentes con la misma clave → 1 id distinto, 10 respuestas 201 | `create_job` idempotente |
| P5.4 | F9 registro: 5 registros concurrentes del mismo nombre → exactamente 1 × 201 | unicidad en `meta` |
| P5.5 | …y 4 × 409 `dataset_already_exists` | idem |
| P5.6 | blobs huérfanos de dataset tras P5.4 ∈ [3 ; 4] | los 5 pasan el pre-chequeo antes de que `meta` registre al primero; se limpian a los 10 min (**no se espera**) |

### A6 — F10/F11: obsolescencia del puntero «modelo activo» entre nodos

Dos versiones v1/v2 del mismo nombre. 20 ensayos alternando `deploy` en n1 y sondeo cada 50 ms en n2 de la versión
anterior hasta recibir 409 `model_not_deployed`. Ventana = desde que vuelve `deploy` hasta el primer 409 en n2.
El arnés comprueba el TTL real leyendo el entorno del proceso `api`.

| ID | Predicción | Razón |
|---|---|---|
| P6.1 | TTL=1000: mediana de la ventana ∈ [300 ; 700] ms | la vista de n2 se refresca cada 1 s; la edad en el `deploy` es uniforme en [0,1] s |
| P6.2 | TTL=1000: máximo ≤ 1150 ms | TTL + una lectura + cadencia del sondeo |
| P6.3 | TTL=1000: en el propio nodo del `deploy` el modelo nuevo se sirve de inmediato (máx ≤ 100 ms) | invalidación local |
| P6.4 | TTL=0: máximo ≤ 200 ms | una lectura ReadIndex por petición |

### A7 — fuera de garantía: `meta` sin quórum (3 procesos `meta` caídos) con inferencia

Modelo desplegado en n4; se matan los `meta` de n1, n2 y n3; inferencias válidas secuenciales desde n4 y
`GET /jobs` durante 45 s. **Fuera del nivel 2**: sirve para medir la ventana de obsolescencia y los plazos.

| ID | Predicción | Razón |
|---|---|---|
| P7.1 | inferencias que empiezan ≤ 25 s tras el fallo: 0 con estado ≠ 200 | stale-if-error (30 s) |
| P7.2 | …su latencia p50 ∈ [4500 ; 6000] ms | **defecto previsto:** cada petición agota el plazo de 5 s de `MetaClient` antes de caer a la vista obsoleta |
| P7.3 | inferencias que empiezan ≥ 36 s tras el fallo: todas 503 `cluster_unavailable` (fracción 1) | ventana agotada |
| P7.4 | `GET /jobs` durante el corte: todas 503 `cluster_unavailable`; p50 ∈ [4500 ; 6000] ms | sin quórum |
| P7.5 | tras revivir los `meta`: primera inferencia < 500 ms en ∈ [1 ; 20] s | elección + TTL |
| P7.6 | **(A7′, tras el arreglo)** inferencias que empiezan ≤ 25 s con latencia > 1000 ms ∈ [0 ; 1] | solo la primera petición que descubre el corte espera el plazo de `meta`; después el modo degradado sirve la vista vieja sin esperar |
| P7.7 | **(A7′)** inferencias que empiezan ≥ 36 s: todas 503 `cluster_unavailable` con p50 ≤ 500 ms | sin vista válida y en modo degradado se falla al instante |

P7.6 y P7.7 se escribieron **después de ver A7** (ver §5); en A7′ no se juzga P7.2, que describía el defecto.

**Riesgo declarado antes de medir:** P7.2 describe un defecto de diseño (la inferencia se queda esperando el plazo
completo de `meta` en cada petición). Si se confirma, se corrige (no reintentar el refresco mientras dure un
enfriamiento tras un fallo) y se **re-mide como A7'**, declarando el cambio como posterior a la medida.

### C — controles del instrumento (se ejecutan ANTES que los demás)

| ID | Predicción | Razón |
|---|---|---|
| PC.1 | un cliente fijado a un `api` caído ve 100 % de fallos (fracción 1) | si el contador solo viera ceros no probaría nada |
| PC.2 | el verificador de «exactamente una vez» marca 1 fantasma si se envían 2 POST sin clave y solo se «aceptó» 1 | control positivo del verificador |
| PC.3 | el TTL leído del entorno del proceso `api` coincide con el esperado | evita etiquetar mal A6 |

## 2. Supuestos e instrumento

- **[Instrumento]** El instante de un `kill -9` de proceso se toma **dentro** del contenedor (como en B2–B4). El de
  `docker kill` se acota en el host (a antes, b después) y se usa `b` como cota.
- **[Instrumento]** Las sondas con `features` vacías (A0, A6, A7) cuentan como **errores** en `GET /inference/stats`
  (el servicio registra `success=False`); no se usan para medir estadísticas.
- **[Instrumento]** «Revivir» un proceso toca `/run/storm/control/start-<proc>`; solo si `storm-nodeinit healthcheck`
  lo da por caído. Entre escenarios se espera: 5 nodos sanos, líder de `meta` presente, 5 workers `ALIVE`.
- **Trabajo acumulado (lección de B4):** cada escenario arranca con 0 jobs `PENDING`/`RUNNING` (el arnés espera a
  drenar, máx. 120 s). Los escenarios sensibles al tiempo (A2, A4, A7) se ejecutan tras `bash scripts/cluster_fresh.sh`.
- **Defectos de rol/token previsibles del instrumento:** el arnés lee `GET /v1/status` y `GET /v1/models|datasets` de
  `meta` con el token `client` (rol permitido). Un 403 ahí sería defecto mío, no del sistema.
- La limpieza de huérfanos de dataset (10 min) **no se espera**: P5.6 mide su creación, no su limpieza (cubierta en B4 R6b).

## 3. Lo que esta campaña NO cubre

Partición de red y sobrecarga (Bloque 6); tres fallos salvo A3-P3.5 y A7; nodo congelado (F3) y pérdida de paquetes
(F4); `Idempotency-Key` con clientes que **no** la envían (declarado at-least-once); sensibilidad del TTL más allá de
1000 y 0; `meta` con cientos de jobs; el límite de memoria de la caché de artefactos del `api`.

## 4. Resultados parciales (se completan al cierre)

| Escenario | Predicciones OK | Fuera / no evaluables |
|---|---|---|
| control | 3/3 | — |
| A0 | 6/6 | — |
| A1 | 7/7 | — |
| A2 | 5/6 | **P2.6** (0,3 s frente a [1 ; 15]): estimación pesimista mía, no un defecto |
| A3 | 3/4 | **P3.2** (6,5–6,7 s en 3 ejecuciones frente a ≤ 3 s): arranque en frío de scikit-learn; ver §5 |
| A3d | 2/2 | primera ejecución de P3.5/P3.6: **no evaluable** (defecto del instrumento) |
| D1–D4 | 22/24 | **Pd.5** en D2 y D3 (4,6 s frente a [8 ; 60]): cota inferior mía mal calibrada; mecanismo sin verificar |
| A5 | 6/6 | — |
| A6 | 4/4 | — |
| A7 | 4/5 | **P7.2**: la mediana ocultaba la cola; ver §5 |

## 5. Cambios posteriores a la medida (declarados)

1. **A3 partido en `a3` y `a3d`** (instrumento). La primera ejecución usó un conjunto de réplicas capturado antes de que el
   reparador lo moviera: `deploy2` devolvió 200 con el modelo activo, legítimamente. `a3d` lee el registro justo antes de matar.
   Los datos de la primera ejecución se conservan y se declaran **no evaluables** para P3.5/P3.6.
2. **Precarga de scikit-learn al arrancar el `api`** (diseño, `serving/warmup.py`). Causa medida: el primer `deploy` de un proceso
   `api` tarda 6,4–7,7 s (5 medidas) frente a 33–42 ms el segundo. Re-medida A/B con la imagen reconstruida:
   **sin precarga 6449 ms; con precarga 78 ms** (P3.2 OK). Dos ejecuciones previas usaron una imagen **sin el parche** (olvido mío:
   el código Python va dentro de la imagen) y se conservan como mediciones válidas de arranque en frío.
3. **Guardia de imagen desactualizada y registro de tiempos por job** (instrumento): el arnés avisa si `serving/warmup.py` falta
   en la imagen y guarda worker y tiempos de cada job, para poder explicar Pd.5.
4. **Modo degradado del puntero activo** (diseño, `DeploymentService`). A7 mostró que con `meta` sin quórum cada petición
   esperaba el plazo completo de 5 s antes de servir la vista vieja (13 inferencias en 25 s: 8 en el primer segundo y ≈ 5 de ≈ 5 s).
   Ahora, tras un fallo, el modelo pasa a degradado: las peticiones no esperan y un único sondeo de fondo comprueba a `meta`.
   Se re-mide como **A7′** con P7.6/P7.7.

## 6. Resultados finales

*(se rellena tras A7′: observado / veredicto por predicción, y la lista de predicciones falladas)*
