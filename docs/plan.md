**El objetivo inmediato no es construir todavía la plataforma distribuida definitiva. Es completar una Fase 1 funcional con Ray, comprender qué capacidades nos proporciona y dejar definido un contrato externo que podamos conservar cuando eliminemos Ray en la Fase 2.**

Te propongo dividir el trabajo en ocho etapas. El orden importa: primero definiremos qué debe hacer el sistema; después construiremos y probaremos los entrenamientos; finalmente integraremos Ray y verificaremos su comportamiento distribuido.

# **Plan de desarrollo de la Fase 1**

**Fase 1 — Prototipo con Ray**

15 % del proyecto

1. **Preparación y reconocimiento**

   Repositorio, entorno, datasets y alcance.
2. **Definición funcional**

   Casos de uso, requisitos y comportamiento esperado.
3. **Experimentos de ML independientes**

   Implementar y validar los entrenamientos seleccionados.
4. **Contrato externo**

   Definir las operaciones y la información que expondrá la plataforma.
5. **Prototipo distribuido con Ray**

   Integrar los entrenamientos y ejecutar trabajos mediante Ray.
6. **Ciclo de vida de modelos**

   Gestionar resultados, artefactos, versiones e inferencia.
7. **Pruebas de concurrencia y fallos**

   Comprobar el comportamiento observable del prototipo.
8. **Documentación y cierre**

   Explicar Ray, congelar el contrato y preparar la Fase 2.

## **Etapa 0. Preparación y reconocimiento**

**Objetivo:** conocer exactamente con qué recursos contamos antes de empezar a implementar.

### **0.1. Revisar el repositorio**

- Comprobar que el repositorio está correctamente creado.
- Definir el lenguaje y la versión de Python.
- Comprobar qué herramientas están instaladas.
- Preparar un entorno virtual y las dependencias iniciales.
- Configurar Git, `.gitignore` y un README inicial.
- Evitar subir datasets grandes o archivos generados innecesariamente al repositorio.

No empezaremos creando una estructura enorme de directorios. La iremos definiendo conforme aparezcan necesidades reales.

### **0.2. Inventariar los datasets**

Actualmente tienes estos cuatro:

| Dataset          | Problema                  | Tipo de aprendizaje       |
| ---------------- | ------------------------- | ------------------------- |
| Auto MPG         | Predicción de consumo     | Regresión supervisada     |
| Spotify Tracks   | Agrupamiento de canciones | No supervisado            |
| AG News          | Clasificación de noticias | Clasificación supervisada |
| Digit Recognizer | Clasificación de dígitos  | Clasificación supervisada |

Hay dos cuestiones que debemos resolver:

- **Spotify:** la orientación menciona modelos supervisados sencillos. Aunque no prohíbe expresamente otros paradigmas, debemos confirmar si el profesor acepta clustering.
- **Auto MPG:** el enlace que compartiste es un notebook de Kaggle, no la página original del dataset. Necesitamos identificar el archivo de datos que descargaste y su procedencia.

Para cada dataset registraremos:

- Nombre y procedencia.
- Formato y tamaño del archivo.
- Número de registros.
- Características disponibles.
- Variable objetivo, cuando exista.
- Preprocesamiento necesario.
- Licencia o condiciones de uso, cuando corresponda.

**Entregable:** inventario de datasets y selección inicial de los problemas que realmente utilizaremos.

## **Etapa 1. Definición funcional del sistema**

**Objetivo:** establecer qué debe poder hacer la plataforma desde el punto de vista de quien la utiliza.

Antes de programar la parte distribuida, debemos tener claro qué significa que el sistema esté funcionando correctamente.

Vamos a definir los principales casos de uso:

1. Registrar o proporcionar un dataset.
2. Solicitar un entrenamiento indicando el problema y sus parámetros.
3. Consultar los trabajos enviados.
4. Consultar el estado de un entrenamiento.
5. Consultar qué worker está ejecutando un trabajo.
6. Consultar las métricas obtenidas.
7. Consultar los modelos generados y sus versiones.
8. Seleccionar un modelo para utilizarlo mediante inferencia.
9. Enviar datos a un modelo desplegado y recibir predicciones.
10. Consultar estadísticas de inferencia.

No significa que debamos construir diez pantallas. Son capacidades funcionales que el sistema debe exponer; pueden estar disponibles mediante una API, una interfaz gráfica o una combinación de ambas.

También definiremos los estados que puede tener un trabajo, qué información devuelve cada operación y qué errores pueden producirse.

**Entregable:** documento de requisitos funcionales y casos de uso.

## **Etapa 2. Implementación y validación de los entrenamientos de ML**

**Objetivo:** conseguir que cada problema de ML pueda entrenarse correctamente de forma independiente, antes de integrarlo con Ray.

Esta etapa es importante porque no queremos confundir errores de los algoritmos con errores de la plataforma distribuida.

Para comenzar, propongo esta selección:

| Problema         | Algoritmo inicial            | Resultado            |
| ---------------- | ---------------------------- | -------------------- |
| Auto MPG         | Linear Regression            | Predicción numérica  |
| Spotify          | K-Means                      | Agrupamientos        |
| AG News          | TF-IDF + Logistic Regression | Categoría de noticia |
| Digit Recognizer | MLP                          | Dígito predicho      |

Spotify quedaría sujeto a la aceptación del profesor. Si no admite aprendizaje no supervisado, lo sustituiríamos por otro problema supervisado.

No necesitamos implementar cuatro algoritmos sofisticados ni comparar una gran cantidad de modelos. Es suficiente con tener entrenamientos correctos, reproducibles y con métricas apropiadas.

Para cada problema debemos comprobar:

- Que el dataset se carga correctamente.
- Que se realiza el preprocesamiento necesario.
- Que el entrenamiento termina correctamente.
- Que se calculan métricas adecuadas.
- Que se puede guardar el modelo entrenado.
- Que posteriormente se puede cargar y utilizar para predecir.

En esta etapa todavía no necesitamos distribuir los entrenamientos.

**Entregable:** cuatro experimentos independientes, ejecutables y validados.

## **Etapa 3. Definición del contrato externo**

**Objetivo:** determinar cómo interactuarán los clientes con la plataforma, independientemente de cómo esté implementada internamente.

Esta es una de las etapas más importantes de toda la Fase 1, porque el contrato externo deberá mantenerse cuando eliminemos Ray en la Fase 2.

Por ejemplo, imaginemos que un cliente solicita un entrenamiento. Debemos establecer:

- Qué información tiene que proporcionar.
- Cómo identifica el dataset.
- Cómo indica qué modelo desea entrenar.
- Qué respuesta recibe al enviar el trabajo.
- Cómo consulta su progreso.
- Qué información obtiene cuando termina.
- Cómo identifica los modelos generados.
- Cómo solicita una predicción.

También definiremos qué información estará disponible para consultar los workers y las estadísticas de ejecución.

**Entregable:** especificación de la API o interfaz externa, con ejemplos de solicitudes, respuestas y errores.

No basta con definir los endpoints: también debemos definir su semántica. Por ejemplo, qué significa que un trabajo esté completado y cuándo se puede afirmar que un modelo está disponible.

## **Etapa 4. Construcción del prototipo distribuido con Ray**

**Objetivo:** integrar los entrenamientos en una plataforma capaz de ejecutar trabajos concurrentemente mediante Ray.

Aquí comenzaremos a trabajar con los conceptos centrales de Ray:

- Tasks.
- Actors.
- Object References.
- Scheduling.
- Concurrencia.
- Ejecución en distintos procesos y workers.
- Comportamiento ante fallos.

No se trata simplemente de utilizar Ray para ejecutar una función en segundo plano. Debemos demostrar que existe ejecución distribuida real, con varios workers y trabajos concurrentes.

Durante esta etapa construiremos el flujo completo de un trabajo:

**Cliente**

Solicita un entrenamiento

**Plataforma**

Registra y gestiona el trabajo

**Ejecución distribuida**

**Worker 1**

Entrenamiento A

**Worker 2**

Entrenamiento B

**Resultados**

Estado, métricas y artefactos

El esquema es ilustrativo del flujo funcional, no una arquitectura que debamos adoptar obligatoriamente.

También documentaremos qué responsabilidades está asumiendo Ray y qué comportamiento estamos obteniendo gracias a él.

**Entregable:** prototipo funcional donde varios trabajos de entrenamiento puedan ejecutarse concurrentemente utilizando Ray.

## **Etapa 5. Ciclo de vida de modelos e inferencia**

**Objetivo:** completar el recorrido desde el entrenamiento hasta la utilización de un modelo.

El sistema no debe limitarse a ejecutar entrenamientos y mostrar sus métricas. La orientación exige que los modelos completados se conviertan en artefactos versionados y durables, y que algunos puedan exponerse mediante una API de inferencia.

Aquí comprobaremos:

- Que el modelo entrenado se guarda como artefacto.
- Que se puede recuperar posteriormente.
- Que cada modelo tiene una identificación y versión.
- Que se conservan las métricas asociadas al entrenamiento.
- Que se puede seleccionar un modelo para servirlo.
- Que la API de inferencia acepta datos y devuelve predicciones.
- Que se registran estadísticas básicas de inferencia.

También debemos distinguir entre el registro de un trabajo y el artefacto producido por él. Que un trabajo aparezca como completado no debería implicar automáticamente que el modelo esté disponible si todavía no se ha confirmado su persistencia.

**Entregable:** flujo funcional completo de entrenamiento, almacenamiento, versionado y serving.

## **Etapa 6. Pruebas de concurrencia y fallos**

**Objetivo:** demostrar que el prototipo funciona bajo situaciones distintas de una ejecución normal.

La orientación no exige únicamente mostrar una ejecución exitosa. También espera que realicemos experimentos con concurrencia y al menos un escenario de fallo.

Prepararemos una campaña inicial con estos escenarios:

| Escenario                          | Qué queremos observar            |
| ---------------------------------- | -------------------------------- |
| Entrenamiento individual           | Funcionamiento normal            |
| Varios trabajos simultáneos        | Concurrencia                     |
| Varios workers                     | Distribución de ejecución        |
| Worker detenido durante un trabajo | Comportamiento ante fallos       |
| Worker reiniciado                  | Recuperación                     |
| Trabajo repetido                   | Comportamiento de los reintentos |
| Varios clientes                    | Comportamiento bajo carga        |

No todos estos experimentos tienen que demostrar garantías definitivas. En la Fase 1 nos interesa observar y documentar qué hace Ray, qué hace nuestra aplicación y qué limitaciones aparecen.

Es especialmente importante comprobar qué ocurre cuando un worker falla después de haber producido un resultado, pero antes de que la plataforma haya confirmado que el artefacto está disponible.

**Entregable:** resultados reproducibles de los experimentos, con registros y conclusiones.

## **Etapa 7. Documentación y cierre de la Fase 1**

**Objetivo:** entregar un prototipo funcional y dejar preparada la transición a la implementación nativa.

La documentación debe incluir:

1. **Descripción del problema:** qué resuelve la plataforma.
2. **Requisitos funcionales:** qué operaciones ofrece.
3. **Contrato externo:** API, operaciones, estados y respuestas.
4. **Diagrama de arquitectura:** componentes y comunicación.
5. **Mapa de dependencias de Ray:** qué mecanismos utilizamos y para qué.
6. **Experimentos:** concurrencia, fallos y resultados.
7. **Limitaciones:** qué garantías no podemos afirmar todavía.
8. **Instrucciones de ejecución:** cómo reproducir el prototipo.
9. **Disclosure de IA:** herramientas utilizadas y alcance de su participación.

Una parte especialmente importante será identificar qué mecanismos nos proporciona Ray. Por ejemplo, qué responsabilidad tiene sobre la ejecución de tareas, el scheduling, el estado de los actores y el tratamiento de fallos.

Al terminar, congelaremos el contrato externo. Eso significa que en la Fase 2 podremos cambiar la implementación interna, pero tendremos que conservar el comportamiento observable que hemos definido.

**Entregable:** prototipo documentado, pruebas reproducibles y contrato externo congelado.

# **Cómo utilizaremos los modelos de lenguaje durante el desarrollo**

No recomiendo pedirle a un agente que implemente toda la plataforma de una vez. Es mucho más efectivo trabajar con tareas pequeñas y verificables.

Utilizaremos los modelos de lenguaje en cuatro funciones:

| Función        | Ejemplo de uso                                        |
| -------------- | ----------------------------------------------------- |
| Investigación  | Comprender Ray, sus primitivas y limitaciones.        |
| Diseño         | Revisar requisitos, casos de uso y contratos.         |
| Implementación | Generar módulos pequeños y pruebas.                   |
| Revisión       | Analizar errores, código, resultados y documentación. |

Para cada tarea seguiremos este ciclo:

**1. Definir la tarea**

Qué debe conseguirse y qué no debe modificarse.

**2. Consultar al modelo**

Explicación, propuesta o implementación acotada.

**3. Revisar y comprender**

Verificar que el código y las decisiones tienen sentido.

**4. Ejecutar pruebas**

Comprobar el comportamiento real.

**5. Documentar y guardar**

Registrar resultados y decisiones en Git.

Hay tres reglas que mantendremos:

- No aceptar código que no podamos explicar.
- No considerar una funcionalidad terminada sin pruebas.
- No permitir que un modelo de lenguaje invente requisitos del profesor o garantías del sistema.

# **Qué haremos primero**

No empezaría todavía a programar Ray. Primero necesitamos conocer el estado real del repositorio y los archivos descargados.

Para comenzar, necesito que me compartas:

1. **El enlace de GitHub del repositorio.**
2. **El árbol de archivos de los datasets descargados**, indicando sus nombres y extensiones. No necesitas subir los datasets completos todavía.
3. **El lenguaje y las versiones de Python/Ray que tienes pensado utilizar**, si ya tomaste esa decisión.

Con eso comenzaremos por la Etapa 0: revisar el repositorio, verificar los datos y preparar una primera estructura de trabajo.