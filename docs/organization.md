```
p01-ml-platform/
│
├── README.md
├── .gitignore
├── .env.example
├── pyproject.toml
├── uv.lock
│
├── configs/
│   ├── platform.yaml
│   ├── ray.yaml
│   └── models.yaml
│
├── docs/
│   ├── requirements.md
│   ├── use-cases.md
│   ├── architecture.md
│   ├── api-contract.md
│   ├── ray-analysis.md
│   ├── decisions/
│   └── experiments/
│
├── datasets/
│   ├── README.md
│   └── .gitkeep
│
├── artifacts/
│   └── .gitkeep
│
├── src/
│   └── ml_platform/
│       │
│       ├── domain/
│       │   ├── jobs.py
│       │   ├── workers.py
│       │   ├── datasets.py
│       │   ├── model_artifacts.py
│       │   ├── metrics.py
│       │   └── enums.py
│       │
│       ├── ml/
│       │   ├── base.py
│       │   ├── registry.py
│       │   │
│       │   ├── preprocessing/
│       │   │   └── ...
│       │   │
│       │   └── problems/
│       │       ├── auto_mpg/
│       │       │   ├── trainer.py
│       │       │   ├── predictor.py
│       │       │   ├── preprocessing.py
│       │       │   └── config.py
│       │       │
│       │       ├── spotify_clustering/
│       │       │   ├── trainer.py
│       │       │   ├── predictor.py
│       │       │   ├── preprocessing.py
│       │       │   └── config.py
│       │       │
│       │       ├── ag_news/
│       │       │   ├── trainer.py
│       │       │   ├── predictor.py
│       │       │   ├── preprocessing.py
│       │       │   └── config.py
│       │       │
│       │       └── digit_recognizer/
│       │           ├── trainer.py
│       │           ├── predictor.py
│       │           ├── preprocessing.py
│       │           └── config.py
│       │
│       ├── application/
│       │   ├── services/
│       │   │   ├── dataset_service.py
│       │   │   ├── job_service.py
│       │   │   ├── model_service.py
│       │   │   └── inference_service.py
│       │   │
│       │   └── interfaces/
│       │       ├── executor.py
│       │       ├── artifact_store.py
│       │       ├── dataset_repository.py
│       │       └── job_repository.py
│       │
│       ├── infrastructure/
│       │   ├── execution/
│       │   │   ├── local/
│       │   │   │   └── executor.py
│       │   │   │
│       │   │   └── ray/
│       │   │       ├── executor.py
│       │   │       ├── workers.py
│       │   │       └── runtime.py
│       │   │
│       │   ├── storage/
│       │   │   ├── local_artifact_store.py
│       │   │   ├── local_dataset_repository.py
│       │   │   └── local_job_repository.py
│       │   │
│       │   └── monitoring/
│       │       └── ...
│       │
│       ├── serving/
│       │   ├── model_loader.py
│       │   └── predictor.py
│       │
│       ├── api/
│       │   ├── routes/
│       │   │   ├── datasets.py
│       │   │   ├── jobs.py
│       │   │   ├── workers.py
│       │   │   ├── models.py
│       │   │   └── inference.py
│       │   │
│       │   ├── schemas/
│       │   │   ├── datasets.py
│       │   │   ├── jobs.py
│       │   │   ├── models.py
│       │   │   └── inference.py
│       │   │
│       │   └── app.py
│       │
│       └── main.py
│
└── tests/
    ├── unit/
    │   ├── domain/
    │   ├── application/
    │   └── ml/
    │
    ├── integration/
    │   ├── api/
    │   ├── execution/
    │   └── storage/
    │
    └── e2e/

```

---

## domain/

- **jobs.py**: representa los trabajos de entrenamiento. Define su información principal: identificador, estado, configuración, fechas de creación y finalización, y worker asignado.

- **workers.py**: representa los workers que ejecutan los trabajos. Contiene información como su identificador, estado y disponibilidad.

- **datasets.py**: representa los datasets registrados en la plataforma. Incluye identificador, nombre, ubicación, formato y metadatos relevantes.

- **model_artifacts.py**: representa los modelos entrenados como artefactos persistentes. Contiene identificador, versión, trabajo de origen, ubicación del archivo y metadatos del entrenamiento.

- **metrics.py**: define cómo se representan las métricas asociadas a los entrenamientos y las inferencias. Por ejemplo, RMSE, accuracy, F1 o tiempo de ejecución.

- **enums.py**: reúne enumeraciones compartidas por el dominio. Por ejemplo, estados de trabajos (PENDING, RUNNING, COMPLETED, FAILED) o estados de workers (ACTIVE, UNAVAILABLE).

---

## ml/

- **base.py**: define las interfaces o contratos comunes que deben cumplir los componentes de ML. Por ejemplo, qué operaciones debe ofrecer un entrenador o un predictor. Permite que el resto de la plataforma interactúe con distintos modelos de una manera uniforme.

- **registry.py**: mantiene un registro de los modelos y problemas disponibles. Permite identificar qué entrenador corresponde a un tipo de trabajo, por ejemplo, auto_mpg o ag_news.

### preprocessing/

Contiene transformaciones reutilizables para preparar los datos antes del entrenamiento o la predicción.

### problems/ (auto_mpg/ spotify_clustering/ ag_news/ digit_recognizer/)

- **trainer.py**: implementa el entrenamiento del modelo. Recibe los datos y la configuración, entrena el algoritmo y produce un modelo entrenado.

- **predictor.py**: implementa cómo utilizar un modelo ya entrenado para realizar predicciones. Separa la inferencia del proceso de entrenamiento.

- **preprocessing.py**: contiene la preparación de datos específica de ese problema, como seleccionar columnas, transformar características o tokenizar texto.

- **config.py**: define los parámetros y opciones del problema y sus algoritmos, como hiperparámetros, proporciones de entrenamiento y validación o número de clusters.

---

## application/

### services/

- **dataset_service.py**: gestiona los datasets: registrarlos, consultar sus datos y validar que estén disponibles para entrenar modelos.

- **job_service.py**: coordina los trabajos de entrenamiento. Recibe solicitudes, crea los jobs, solicita su ejecución y actualiza su estado.

- **model_service.py**: gestiona los modelos entrenados y sus versiones. Permite consultar los modelos disponibles y acceder a sus artefactos.

- **inference_service.py**: coordina las solicitudes de predicción, seleccionando el modelo correspondiente y registrando estadísticas de inferencia.

### interfaces/

- **executor.py**: define cómo solicitar la ejecución de un trabajo de entrenamiento y consultar su resultado. Puede tener una implementación basada en Ray en la fase 1 y otra propia en la fase 2.

- **artifact_store.py**: define cómo guardar y recuperar los archivos de los modelos entrenados.

- **dataset_repository.py**: define cómo registrar, consultar y recuperar la información de los datasets.

- **job_repository.py**: define cómo guardar, consultar y actualizar la información de los trabajos de entrenamiento.

---

## infrastructure/

### execution/

Contiene las implementaciones encargadas de ejecutar los trabajos de entrenamiento.

#### local/

- **executor.py**: implementa la ejecución local de los trabajos, sin utilizar Ray. Es útil para probar los modelos y la lógica de aplicación sin levantar un entorno distribuido.

#### ray/

- **executor.py**: implementa la interfaz executor.py de **application/** utilizando Ray. Recibe las solicitudes de entrenamiento y las delega al entorno Ray.

- **workers.py**: define las funciones o actores que ejecutan los trabajos de entrenamiento dentro de Ray.

- **runtime.py**: gestiona la inicialización, conexión y configuración del entorno de ejecución de Ray.

### storage/

- **local_artifact_store.py**: guarda y recupera los archivos de los modelos entrenados, por ejemplo, pesos, parámetros y otros artefactos.

- **local_dataset_repository.py**: gestiona el registro y acceso a los datasets almacenados localmente.

- **local_job_repository.py**: persiste la información de los trabajos, como su identificador, estado, configuración y resultados.

### monitoring/

Contiene los mecanismos de observabilidad de la plataforma: registros (logs), métricas y posiblemente trazas. Permite conocer qué está ocurriendo durante la ejecución, detectar errores y analizar el comportamiento del sistema.

---

## serving/

- **model_loader.py**: localiza y carga en memoria los artefactos de un modelo entrenado. Por ejemplo, recupera una versión específica desde **artifacts/** y reconstruye el modelo para poder utilizarlo.

- **predictor.py**: recibe los datos de entrada y ejecuta las predicciones utilizando el modelo cargado. Puede encargarse también de preparar las entradas y adaptar las salidas al formato esperado.

---

## api/

- **app.py**: crea y configura la aplicación web, registra las rutas, configura middleware y otros componentes comunes de la API.

### routes/

- **datasets.py**: endpoints para registrar datasets, consultar los disponibles y obtener información sobre ellos.

- **jobs.py**: endpoints para crear trabajos de entrenamiento y consultar su estado, resultados y métricas.

- **workers.py**: endpoints para consultar los workers registrados, su estado y los trabajos que tienen asignados.

- **models.py**: endpoints para listar modelos entrenados, consultar sus versiones y obtener información sobre sus artefactos.

- **inference.py**: endpoints para enviar datos a un modelo desplegado y recibir predicciones.

### schemas/

Define la estructura de los datos que entran y salen de la API. Por ejemplo, qué campos debe incluir una solicitud para crear un trabajo y qué información devuelve la consulta de su estado.

- **datasets.py**: estructuras de solicitudes y respuestas relacionadas con datasets.

- **jobs.py**: estructuras para crear trabajos y consultar sus estados y resultados.

- **models.py**: estructuras para representar modelos, versiones y sus metadatos.

- **inference.py**: estructuras para enviar datos de entrada y devolver predicciones.
