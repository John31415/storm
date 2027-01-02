# STORM — meta

Extraído de la sección 3 del [informe](../../report/informe.pdf).

## 3.3 Metadatos: consenso (meta)

| Campo              | Contenido                                                                     |
|:-------------------|:------------------------------------------------------------------------------|
| Responsabilidad    | Única fuente de verdad: decide el orden de todos los cambios de estado        |
| Ubicación          | Go, cinco réplicas, puerto 7001                                               |
| Entradas y salidas | Rutas `/v1/...` para `api` y `worker`; `POST /raft/v1/message` entre réplicas |
| Estado             | Registro de Raft, mandato y voto en disco; máquina de estados en memoria      |
| Dependencias       | Disco local y otras dos réplicas                                              |
| Protocolo          | Raft propio sobre HTTP y JSON                                                 |

**Elección.** Cada réplica es líder, candidata o seguidora. Un seguidor sin noticias durante un tiempo aleatorio entre 500 y 1000 ms incrementa el mandato, se vota y pide votos. Una réplica vota una sola vez por mandato y solo a quien tenga un registro al menos tan actualizado como el suyo. Con tres votos hay líder.

**Replicación y confirmación.** El líder añade cada cambio a su registro, lo sincroniza a disco y lo envía. Un seguidor solo acepta si coincide la entrada anterior y solo borra entradas ante un conflicto real. Una entrada queda confirmada cuando tres réplicas la tienen y pertenece al mandato actual. Por eso cada líder nuevo empieza añadiendo una entrada vacía.

**Lecturas linealizables.** Antes de responder, el líder exige que una mayoría le reconozca con un latido enviado **después** de recibir la lectura. Así un líder ya sustituido no puede devolver datos viejos. Un líder que deja de oír a la mayoría abdica.

**Registro en disco.** Un solo fichero al que solo se añade. Cada registro lleva dos sumas de control, una de su longitud y otra de su contenido: sin la primera, un bit dañado en la longitud parecería un final cortado y se descartarían en silencio entradas confirmadas. Un final incompleto se recorta; un daño en medio impide arrancar. La cabecera fija el nodo y el conjunto de réplicas, para no mezclar clústeres por error. Nada se responde antes de sincronizar (mediana medida de 6 ms).

**Máquina de estados.** Los comandos son deterministas: no usan reloj ni azar. Las marcas de tiempo viajan dentro del comando y el identificador del modelo se deriva del trabajo. Un comando rechazado también ocupa su entrada y falla igual en todas las réplicas.

| Comando                                      | Efecto                                                                                  |
|:---------------------------------------------|:----------------------------------------------------------------------------------------|
| `create_dataset`, `create_job`               | Crean el registro; repetidos con el mismo contenido devuelven el existente              |
| `register`, `expire_worker`, `retire_worker` | Gestionan la membresía de los workers                                                   |
| `assign`, `abandon`                          | Asignan un intento o dan el trabajo por perdido                                         |
| `started`, `commit`, `fail`                  | Transiciones que informa el worker; `commit` marca el trabajo y crea el modelo a la vez |
| `set_active`                                 | Cambia el modelo activo de un nombre                                                    |
| `set_replicas`                               | Actualiza dónde está un fichero, comparando antes el conjunto anterior                  |

**Temporizadores.** Latido cada 100 ms, elección entre 500 y 1000 ms (tolera perder cuatro latidos), llamada de 300 ms. El intervalo aleatorio reduce los votos divididos.

**Por qué Raft.** Un esquema primario y respaldo no resuelve quién es el primario tras una partición. Con cinco réplicas y quórum de tres se toleran dos caídas.

**Fallos.** Con dos réplicas caídas se sigue trabajando. La que vuelve relee su disco y el líder la pone al día. Sin mayoría se responde `503`. Si falla la escritura en disco, la réplica se detiene.

**Recortes.** No hay *snapshots* (el registro crece), ni fase previa de votación (*Pre-Vote*), ni cambios de miembros. Un nodo lento o con pérdida de paquetes puede provocar elecciones repetidas (capítulo 5).

## 3.4 Metadatos: planificación y membresía

| Campo              | Contenido                                                                                                 |
|:-------------------|:----------------------------------------------------------------------------------------------------------|
| Responsabilidad    | Saber qué workers viven, asignar trabajos y reasignarlos                                                  |
| Ubicación          | Dentro del `meta` líder                                                                                   |
| Entradas y salidas | `register`, `heartbeat`, `claim`, `started`, `commit`, `fail`; respuestas con asignaciones y revocaciones |
| Estado             | Replicado: workers y asignaciones. Solo en memoria del líder: últimos latidos                             |
| Dependencias       | El consenso                                                                                               |
| Protocolo          | HTTP con *token* `worker`; decisiones propuestas como comandos de Raft                                    |

**Cómo decide.** Cada 200 ms, y solo si es líder:

1.  Si acaba de ser elegido, considera recién vistos a todos los workers e intentos (periodo de gracia).

2.  Expira los workers sin latido durante 7 s y los intentos que su worker dejó de declarar.

3.  Reasigna cada trabajo sin asignación válida al worker vivo con menos carga, excluyendo el anterior si hay otro. El intento perdido libera su hueco.

4.  Con tres intentos agotados, marca el trabajo como `FAILED`.

El worker **pide** su trabajo con `claim`; `meta` no le llama. En la respuesta al latido recibe la lista de intentos que ya no le pertenecen y debe detener. Cada propuesta comprueba el intento y la encarnación anteriores, así que un ciclo duplicado o un líder antiguo no tienen efecto.

**Por qué los latidos no pasan por Raft.** Serían cinco escrituras a disco por segundo en un registro que no se compacta. El líder los confirma con una lectura linealizable, de modo que un líder depuesto no puede renovar un *lease*, y el nuevo compensa la falta de historia con la gracia.

**Fallos.** Un líder nuevo reconstruye la cola desde el estado replicado; en las pruebas no expiró en falso ningún trabajo en curso. Una sospecha equivocada repite cómputo, pero el *fencing* impide dos resultados.

## 3.5 Metadatos: reparación de réplicas

| Campo              | Contenido                                                                      |
|:-------------------|:-------------------------------------------------------------------------------|
| Responsabilidad    | Mantener tres copias de cada fichero y limpiar los huérfanos                   |
| Ubicación          | Dentro del `meta` líder                                                        |
| Entradas y salidas | Inventario de cada `store`, órdenes de copia y borrado, comando `set_replicas` |
| Estado             | Observaciones en memoria sobre qué `store` no responde                         |
| Dependencias       | El consenso y los `store`                                                      |
| Protocolo          | HTTP con *token* `node`                                                        |

**Cómo decide.** Cada 2 s (200 ms si queda trabajo) pide el inventario a los cinco `store`. Si un `store` responde y le falta el fichero, la copia está perdida; si no responde, se espera 5 s. Elige como origen una copia confirmada y copia hasta volver a tres, priorizando los ficheros con más riesgo y de dos en dos. El planificador de reparaciones es una función pura, sin red ni reloj, y se prueba con casos y propiedades.

**Limpieza.** Borra artefactos de trabajos terminados, desconocidos o de intentos superados (con 30 s de antigüedad) y datasets sin registrar (10 minutos). Consulta primero el inventario y después el registro, y nunca borra una copia registrada. **No promueve huérfanos a modelos:** las métricas solo las tenía el worker que falló.

**Fallos.** Un líder nuevo reinicia las observaciones y espera de nuevo antes de dar copias por perdidas. Dos límites: una copia colgada puede frenar el ciclo hasta 65 s (sin medir) y las copias sobrantes de un nodo que vuelve no se recolectan.
