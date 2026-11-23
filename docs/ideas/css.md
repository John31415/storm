# Especificación visual y de diseño de la interfaz

## 1. Identidad visual

Diseñar una interfaz web con una estética editorial clásica, elegante y ligeramente académica, inspirada en publicaciones históricas, documentos impresos y dashboards analíticos modernos.

La interfaz debe transmitir rigor, organización y sofisticación. Combinar elementos visuales tradicionales con una estructura funcional contemporánea.

Evitar la estética tecnológica genérica: no utilizar fondos negros predominantes, gradientes llamativos, efectos de neón, transparencias excesivas ni sombras pronunciadas. La identidad debe construirse principalmente mediante la paleta cromática, la tipografía y las proporciones de los componentes.

## 2. Paleta cromática

Implementar dos temas visuales alternativos:

**Tema claro — Pergamino**

- Fondo principal: `#F4EAD2`.
- Superficies y tarjetas: `#FBF5E4`.
- Superficies secundarias, controles y elementos destacados: `#EFE2C3`.
- Texto principal: `#2B0D12`.
- Texto secundario: `#4A1520`, con aproximadamente 72 % de opacidad.
- Bordes y separadores: `#4A1520`, con aproximadamente 15 % de opacidad.
- Dorado: `#8F7433`.
- Color de acento: `#6D222E`.
- Azul secundario: `#2F6AA3`.
- Rojo secundario: `#AF3227`.
- Texto sobre elementos de acento: `#FBF4E4`.

**Tema oscuro — Vino**

- Fondo principal: `#2B0D12`.
- Superficies y tarjetas: `#3A121A`.
- Superficies secundarias: `#4A1720`.
- Texto principal: `#FBF4E4`.
- Texto secundario: `#FBF4E4`, con aproximadamente 66 % de opacidad.
- Bordes y separadores: blanco, con aproximadamente 14 % de opacidad.
- Dorado: `#D6C499`.
- Color de acento: `#FDB830`.
- Azul secundario: `#7FB3E4`.
- Rojo secundario: `#F0735F`.
- Texto sobre elementos de acento: `#2B0D12`.

Los dos temas deben conservar la misma estructura, jerarquía y geometría. Únicamente cambian las variables cromáticas.

La paleta debe utilizarse consistentemente: los colores de acento identifican estados activos y elementos importantes; el azul y el rojo permiten diferenciar categorías o resultados; el dorado se reserva para detalles especiales y elementos destacados.

## 3. Tipografía

Utilizar dos familias tipográficas con funciones claramente diferenciadas:

- **Cinzel:** tipografía serif para títulos, encabezados, nombres destacados, cifras importantes y elementos de identidad. Utilizar pesos entre 600 y 700.
- **Jost:** tipografía sans-serif para el contenido general, navegación, formularios, descripciones, tablas y controles. Utilizar pesos entre 300 y 600.

Configuración general:

- Texto base: 16 px, peso 400 y altura de línea 1.5.
- Títulos principales: 22–30 px, Cinzel, peso 600.
- Encabezados secundarios: 15–18 px, Cinzel, peso 600.
- Valores numéricos destacados: 20–30 px, Cinzel.
- Etiquetas y metadatos: 11–14 px, Jost.
- Texto auxiliar: colores secundarios con menor contraste.

Los encabezados deben tener un espaciado entre caracteres ligeramente ampliado, aproximadamente 0.02em.

La combinación de ambas tipografías es fundamental para conseguir la identidad editorial buscada.

## 4. Estructura general y navegación

Utilizar una distribución de dos columnas:

- Barra lateral izquierda de aproximadamente 216 px.
- Área principal ocupando todo el espacio restante.
- Altura mínima equivalente al viewport.

**Barra lateral:**

- Fondo correspondiente al color de superficie principal.
- Separador vertical fino en el borde derecho.
- Posición fija durante el desplazamiento mediante sticky.
- Padding aproximado de 16 px vertical y 12 px horizontal.
- Logotipo o identificador de la aplicación en la parte superior.
- Navegación vertical con iconos y etiquetas.
- Elemento activo con fondo de color de acento y texto contrastante.
- Elementos inactivos con texto secundario.
- Efecto hover mediante cambio de fondo a la superficie secundaria.
- Posibilidad de incluir un pequeño panel informativo en la parte inferior.

Los elementos de navegación deben tener una altura mínima de 40 px y esquinas redondeadas de 9 px.

**Área principal:**

- Padding aproximado de 14–20 px.
- Barra superior con buscador y selector de tema.
- Encabezado de página con título y descripción.
- Contenido organizado en tarjetas y secciones.
- Espaciado uniforme entre componentes, generalmente entre 10 y 14 px.

## 5. Tarjetas y superficies

Las tarjetas constituyen el principal mecanismo de organización visual.

Características:

- Fondo de superficie principal.
- Borde fino de bajo contraste.
- Esquinas redondeadas de 12–14 px.
- Padding interno de 12–16 px.
- Separación entre tarjetas de aproximadamente 10–14 px.
- Sin sombras pronunciadas.
- Sin gradientes decorativos como tratamiento habitual.

Utilizar una cuadrícula flexible de 12 columnas para organizar los contenidos.

Las tarjetas pueden ocupar distintas proporciones de la cuadrícula según su importancia y contenido.

Los elementos secundarios dentro de una tarjeta deben utilizar el color de superficie secundaria, permitiendo establecer jerarquías sin introducir nuevos colores.

## 6. Indicadores y métricas

Los indicadores numéricos deben tener una presentación diferenciada:

- Cifras grandes en Cinzel.
- Etiquetas descriptivas en Jost.
- Superficie de fondo principal.
- Borde sutil y esquinas redondeadas de aproximadamente 10–13 px.
- Colores alternos para destacar diferentes categorías.

Distribuir los indicadores en cuadrículas adaptables, preferiblemente con dos o más columnas.

Las cifras importantes deben ser visualmente predominantes, pero sin recurrir a tamaños exagerados ni efectos decorativos.

## 7. Formularios y controles

Los campos de entrada, selectores y filtros deben integrarse visualmente con las tarjetas.

Características:

- Fondo de superficie secundaria.
- Borde fino de bajo contraste.
- Esquinas redondeadas de 9–12 px.
- Altura mínima habitual de 40–44 px.
- Padding horizontal de 8–13 px.
- Tipografía Jost.
- Color de texto principal.

Al recibir el foco, el borde debe cambiar al color de acento. Puede utilizarse un halo muy discreto alrededor del control.

Los selectores segmentados deben presentar opciones contiguas dentro de un contenedor con borde y esquinas redondeadas. La opción activa utiliza el color de acento y el texto contrastante.

Los filtros deben organizarse horizontalmente cuando exista espacio suficiente, permitiendo que se distribuyan en varias líneas cuando sea necesario.

## 8. Tablas y visualización de datos

Las tablas deben priorizar la legibilidad y la densidad informativa.

Características:

- Sin bordes verticales predominantes.
- Separadores horizontales finos.
- Encabezados con texto secundario y peso normal.
- Filas compactas.
- Padding aproximado de 5–8 px.
- Tipografía Jost de 13–15 px.
- Valores numéricos alineados a la derecha y con cifras tabulares.
- Encabezados de tablas con fondo de superficie principal.

Las tablas extensas deben permitir desplazamiento horizontal y vertical, manteniendo visibles los encabezados y, cuando resulte necesario, las primeras columnas.

Incorporar indicadores gráficos discretos en las celdas cuando aporten información adicional: barras de progreso, porcentajes, etiquetas y pequeños indicadores de color.

Las filas interactivas deben cambiar al color de superficie secundaria durante el hover.

## 9. Gráficos y elementos analíticos

Los gráficos deben integrarse visualmente con el resto del dashboard.

Utilizar:

- Azul para una categoría de datos.
- Color de acento para otra categoría.
- Rojo para resultados alternativos o negativos.
- Dorado para referencias y elementos especiales.

Las barras deben ser compactas, con extremos ligeramente redondeados.

Los indicadores de progreso deben utilizar fondos de bajo contraste y rellenos de color sólido.

Las leyendas deben ser pequeñas, discretas y acompañadas de indicadores geométricos de color.

Las matrices de calor deben utilizar celdas pequeñas con esquinas ligeramente redondeadas y una leyenda explicativa.

Evitar fondos decorativos, efectos tridimensionales y elementos innecesarios alrededor de los gráficos.

## 10. Elementos auxiliares

**Etiquetas y badges:**

- Forma de píldora.
- Fondo de superficie secundaria.
- Borde sutil.
- Padding horizontal de 8–10 px.
- Texto pequeño.
- Color de acento para estados seleccionados.

**Chips:**

- Forma completamente redondeada.
- Fondo secundario.
- Borde fino.
- Padding aproximado de 5 px vertical y 12 px horizontal.
- Posibilidad de incluir iconos y acciones de eliminación.

**Paneles informativos:**

- Fondo secundario.
- Borde izquierdo de 3–4 px.
- Esquinas redondeadas únicamente en el lado derecho.
- Color de borde dorado o rojo según el significado.
- Padding de 10–14 px.

**Ventanas modales:**

- Fondo de superficie principal.
- Borde fino.
- Esquinas redondeadas de 16 px.
- Sombra oscura moderada.
- Fondo exterior oscurecido y ligeramente desenfocado.
- Cabecera y cuerpo separados por un borde horizontal.
- Botón de cierre circular.

**Buscadores:**

- Contenedor redondeado de 12 px.
- Fondo secundario.
- Borde fino.
- Icono discreto.
- Campo de texto sin borde independiente.
- Botón de acción con fondo de acento.
- Resultados desplegables con fondo de superficie principal y sombra moderada.

## 11. Geometría y lenguaje visual

Mantener una geometría consistente en toda la aplicación:

- Esquinas de 8–10 px para controles pequeños.
- Esquinas de 11–14 px para tarjetas.
- Esquinas de 16 px para ventanas modales.
- Píldoras para etiquetas y selectores segmentados.
- Bordes de 1 px con bajo contraste.
- Separadores horizontales y verticales discretos.
- Padding y márgenes sistemáticos.
- Ausencia de contornos gruesos y sombras excesivas.

Los elementos deben sentirse integrados en una misma composición, evitando que cada componente parezca pertenecer a un sistema de diseño diferente.

## 12. Diseño adaptable

La interfaz debe ser completamente responsive.

**Escritorio (más de 980 px):**
- Barra lateral vertical de 216 px.
- Contenido distribuido en varias columnas.
- Tarjetas con diferentes anchos.
- Indicadores y gráficos en composiciones densas.

**Tablets (760–980 px):**
- Reducir el número de columnas.
- Reorganizar las tarjetas.
- Evitar elementos demasiado estrechos.
- Mantener la navegación accesible.

**Móviles (hasta 760 px):**
- Eliminar la barra lateral vertical y convertirla en una cabecera horizontal.
- Mostrar la navegación en una fila desplazable horizontalmente.
- Utilizar una sola columna para el contenido principal.
- Organizar los indicadores en dos columnas cuando exista espacio.
- Convertir los formularios y barras superiores en distribuciones verticales.
- Permitir desplazamiento horizontal en tablas extensas.
- Reducir moderadamente los tamaños de fuente y el padding.

## 13. Criterios generales de implementación

La identidad visual debe mantenerse consistente en todas las páginas y componentes.

Priorizar la claridad de la información, la jerarquía tipográfica, la organización modular y el contraste entre superficies.

Utilizar variables CSS para los colores, radios, bordes y demás propiedades recurrentes, permitiendo cambiar de tema sin modificar individualmente los componentes.

Los estados hover, focus, active y disabled deben estar definidos de manera uniforme.

El resultado debe parecer una aplicación analítica profesional con una identidad editorial clásica, no una plantilla genérica de administración ni una interfaz tecnológica futurista.

La estética debe surgir de la combinación de pergamino, vino, dorado, tipografía serif y componentes analíticos modernos.
