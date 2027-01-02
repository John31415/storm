# STORM — API

Extraído de la sección 3 del [informe](../../report/informe.pdf).

## 3.1 Cliente

| Campo              | Contenido                                      |
|:-------------------|:-----------------------------------------------|
| Responsabilidad    | Elegir una API y conmutar ante un fallo        |
| Ubicación          | Fuera del sistema                              |
| Entradas y salidas | Peticiones HTTP a la API pública               |
| Estado             | La lista de direcciones de las cinco API       |
| Dependencias       | Al menos una API viva y en el lado mayoritario |
| Protocolo          | El contrato público                            |

**Cómo decide.** Ante un error de conexión prueba el nodo siguiente. Ante un `503` solo cambia de nodo si repetir es seguro, y como máximo una vuelta; `POST /jobs` necesita `Idempotency-Key` para repetirse.

**Por qué.** El contrato expone una dirección por petición. Un balanceador delante de las API ocultaría la conmutación por fallo, que es una operación distribuida que el proyecto debe gestionar.

**Fallos.** Es el punto único de la API pública: un cliente fijado a una API caída o en la minoría pierde el servicio aunque el clúster funcione. Medido en una partición: sin conmutación fallaron todas sus peticiones; con ella, ninguna de 69.

## 3.2 API de nodo (api)

| Campo              | Contenido                                                                                                |
|:-------------------|:---------------------------------------------------------------------------------------------------------|
| Responsabilidad    | Servir el contrato público, traducirlo a `meta` y `store` y ejecutar la inferencia                       |
| Ubicación          | Python (FastAPI), uno por nodo, puerto 8000                                                              |
| Entradas y salidas | HTTP público; rutas `/v1/...` de `meta` y `store`; `GET /internal/inference/samples` entre API           |
| Estado             | Nada autoritativo: caché de ficheros por *hash*, vista del modelo activo y registro local de inferencias |
| Dependencias       | Mayoría de `meta`; tres `store` para registrar un dataset y uno para leer                                |
| Protocolo          | HTTP y JSON con *token* `client` (`node` entre API)                                                      |

**Cómo habla con `meta`.** Prueba primero el nodo propio y recuerda la última réplica que respondió con autoridad. Ante `not_leader` o un error de red pasa a la siguiente. Un `no_quorum` en una escritura es resultado desconocido y se reintenta **con el mismo identificador**; un error `4xx` es definitivo. Cada intento dura como máximo 1 s y la operación completa 5 s, más que el peor hueco sin líder observado (unos 4,2 s).

**Registro de un dataset.** Valida que la ruta no salga del directorio permitido, genera el identificador, calcula el SHA-256, sube el fichero a tres `store` y solo entonces registra el dataset en `meta`. Si falla a mitad no queda ningún dataset registrado, y los ficheros sueltos se borran a los 10 minutos.

**Inferencia.** Guarda por modelo la última lectura del puntero activo:

1.  Si tiene 1 s o menos, la usa sin consultar a `meta`.

2.  Si no, hace una lectura linealizable.

3.  Si `meta` no responde y la vista tiene 30 s o menos, la usa y pasa a **modo degradado**: las peticiones siguientes no esperan y un sondeo de fondo intenta recuperar la conexión.

4.  Sin vista válida, responde `503`.

El artefacto se descarga de una réplica a un fichero temporal, se compara su SHA-256 con el registrado en `meta` y solo si coincide entra en la caché. Como el contenido es inmutable, esa caché no puede quedar obsoleta. Al activar una versión, primero se carga el modelo y después se cambia el puntero.

**Orden de las réplicas.** El nodo propio primero y el resto por `sha256(clave, nodo)`. El mismo algoritmo está en Go y en Python, y ambos se prueban contra una tabla común de casos.

**Estadísticas.** Cada API guarda sus inferencias en una base local. Quien atiende `GET /inference/stats` pide las muestras a las demás, con 1 s de plazo, y calcula sobre la unión: un p95 no se puede componer a partir de percentiles por nodo.

**Por qué este diseño.** Sin estado autoritativo, cualquier API viva equivale a otra. El plazo de 1 s para el puntero no busca latencia (la lectura cuesta unos 7 ms) sino disponibilidad durante una elección y menos carga en el líder.

**Fallo propio.** El cliente cambia de nodo. Faltan temporalmente sus estadísticas. Al volver precarga las librerías de aprendizaje; sin esa precarga el primer despliegue tardaba entre 6,4 y 7,7 s.

**Fallo de dependencias.** Sin mayoría, las escrituras y las lecturas sin caché dan `503`. Como mucho 16 peticiones esperan a `meta`; las demás se rechazan de inmediato (antes de ese límite, el p95 de la inferencia llegaba a 36 s). Si una réplica falta o está corrupta prueba la siguiente; si fallan todas, `model_artifact_unavailable`.
