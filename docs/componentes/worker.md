# STORM — worker

Extraído de la sección 3 del [informe](../../report/informe.pdf).

## 3.7 Agente de entrenamiento (worker)

| Campo              | Contenido                                                                                                       |
|:-------------------|:----------------------------------------------------------------------------------------------------------------|
| Responsabilidad    | Ejecutar las asignaciones y publicar su resultado                                                               |
| Ubicación          | Go, uno por nodo, puerto 7003, un trabajo a la vez                                                              |
| Entradas y salidas | Hacia `meta`: registro, latido, petición de trabajo, inicio, resultado o fallo. Hacia `store`: dataset y modelo |
| Estado             | Intentos en curso, encarnación, intentos abandonados y caché de datasets                                        |
| Dependencias       | Mayoría de `meta` y tres `store`                                                                                |
| Protocolo          | HTTP y JSON con *token* `worker`                                                                                |

**Ciclo.** Se registra, envía un latido cada segundo con los intentos que ejecuta y, si tiene hueco, pide trabajo cada 500 ms. Para cada asignación avisa del inicio (si el intento ya no es válido, no ejecuta nada), descarga el dataset verificándolo, lanza el entrenamiento, sube el modelo a tres `store` y envía `commit`.

**Cómo decide.**

- Si pasan 5 s sin un latido confirmado, **mata sus entrenamientos** y vuelve a registrarse. Un temporizador independiente lo hace aunque un latido se haya quedado colgado.

- Mata también los intentos que `meta` le revoca.

- Si el resultado de un `commit` es desconocido, repite el mismo, que es idempotente. Si recibe `409`, lo descarta.

- Si el entrenamiento muere por una señal que él no envió, no informa un fallo: deja de declarar el intento para que venza su *lease* y `meta` lo reasigne.

**Por qué 5 s y 7 s.** El peor hueco sin respuesta que debe tolerar un worker sano es de unos 4,2 s (una elección más un intento fallido). El worker cuenta desde que **envía** el latido y el líder desde que lo **recibe**, así que con 5 s frente a 7 s el entrenamiento aislado muere antes de que se pueda reasignar.

**Fallos.** Si cae el agente, el sistema operativo mata su entrenamiento, el líder lo expira y reasigna; al volver tiene una encarnación nueva. Si no consigue tres copias informa `artifact_upload_failed`, y si no puede leer ninguna copia del dataset, `dataset_unavailable`. Ambos son definitivos.

## 3.8 Proceso de entrenamiento

| Campo              | Contenido                                                                             |
|:-------------------|:--------------------------------------------------------------------------------------|
| Responsabilidad    | Entrenar un modelo                                                                    |
| Ubicación          | Subproceso de Python que lanza el `worker`                                            |
| Entradas y salidas | Un JSON por la entrada estándar; una línea JSON por la salida y el fichero del modelo |
| Estado             | Ninguno que sobreviva                                                                 |
| Dependencias       | El dataset local                                                                      |
| Protocolo          | Tuberías del sistema operativo; no usa la red                                         |

**Cómo decide.** Responde `ok` con las métricas y el fichero, o `ok: false` con `training_error`. No conoce `meta` ni `store`.

**Por qué un proceso aparte.** El código de aprendizaje se conserva en Python y el agente puede matarlo al perder el *lease*, junto con los hilos que haya creado.

**Fallos.** Un error del algoritmo o una salida con código de error son definitivos (`training_error`, `runner_crashed`): repetir un error determinista solo gasta recursos. Una muerte por señal, como un `kill` externo o la falta de memoria, se reintenta dentro de los tres intentos.

## 3.9 Supervisor del nodo (nodeinit)

| Campo              | Contenido                                       |
|:-------------------|:------------------------------------------------|
| Responsabilidad    | Arrancar y vigilar los cuatro procesos del nodo |
| Ubicación          | Go, uno por contenedor                          |
| Entradas y salidas | Señales del sistema y comprobación de vida      |
| Estado             | Los procesos lanzados                           |
| Dependencias       | Ninguna                                         |
| Protocolo          | Procesos y señales                              |

**Cómo decide.** Lanza cada proceso en su propio grupo. Por defecto **no reinicia** ninguno, para que matar un proceso sea un fallo real y observable; se puede activar el reinicio por configuración.

**Por qué.** Permite inyectar fallos de un proceso sin tumbar el nodo.

**Fallos.** Si muere, muere el nodo entero: se cubre como un fallo de nodo.
