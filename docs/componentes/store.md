# STORM — store

Extraído de la sección 3 del [informe](../../report/informe.pdf).

## 3.6 Almacén de ficheros (store)

| Campo              | Contenido                                                                                     |
|:-------------------|:----------------------------------------------------------------------------------------------|
| Responsabilidad    | Guardar ficheros inmutables (datasets y modelos) y servirlos íntegros                         |
| Ubicación          | Go, uno por nodo, puerto 7002                                                                 |
| Entradas y salidas | Subir, leer, consultar y borrar un fichero; copiarlo desde otro `store`; listar el inventario |
| Estado             | Un fichero por clave, con una cabecera que guarda su SHA-256                                  |
| Dependencias       | Disco local                                                                                   |
| Protocolo          | HTTP, cuerpo binario, *checksum* en cabecera y *token* por rol                                |

| Ruta                                 | Quién                        | Efecto                                                                    |
|:-------------------------------------|:-----------------------------|:--------------------------------------------------------------------------|
| `PUT`, `GET`, `HEAD /v1/blobs/{key}` | Según el prefijo de la clave | `201` nuevo, `200` ya existía, `409` otro contenido, `422` *hash* erróneo |
| `DELETE /v1/blobs/{key}`             | `node`                       | Borra solo si el *checksum* coincide                                      |
| `POST /v1/pull/{key}`                | `node`                       | Copia el fichero desde otro `store` y verifica lo recibido                |
| `GET /v1/inventory`                  | `node`                       | Claves, tamaños, *checksums* y antigüedad                                 |

**Cómo decide.** Escribe en un fichero temporal, lo sincroniza a disco y lo publica con `link`, que falla si el destino ya existe: dos subidas simultáneas con contenido distinto nunca se pisan. Sincroniza el directorio y solo entonces responde. Al leer recalcula el *hash*; si no coincide, aparta el fichero y responde con error, de modo que el reparador lo ve como perdido. Al arrancar borra los temporales.

**Cómo escriben los clientes.** El `worker` y la API calculan el *hash*, ordenan los cinco `store` (el propio primero y el resto de forma determinista a partir de la clave) y suben en paralelo a tres. Si uno falla prueban el siguiente, hasta 30 s. Sin tres confirmaciones la operación falla. Para leer prueban las réplicas registradas y aceptan la primera cuyo *hash* coincide con el de `meta`.

**Por qué este diseño.** El `store` no toma ninguna decisión global: qué copias existen lo decide `meta`. Por eso no necesita consenso. Se exigen tres copias y no dos porque las dos podrían estar justo en los nodos que caen; con dos nodos caídos quedan tres, así que exigirlas no cuesta disponibilidad dentro del modelo de fallos.

**Fallos.** Si cae uno, las lecturas usan otra réplica y las escrituras van a los que quedan. Con tres o más caídos no se pueden crear datasets ni modelos. No hay verificación periódica: la corrupción de un fichero que nadie lee no se detecta.
