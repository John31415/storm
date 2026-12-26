BLOQUE 7 — Informe de arquitectura (Fase 2 de STORM)

Bloques 1 a 6 cerrados y subidos en la rama native-go-runtime. Hoy es el último bloque.
Entrega del informe: 1 de enero de 2027, 23:59 UTC−04:00. Límite interno: 31 de diciembre.
CONTEXTO_FASE2.md manda sobre este mensaje; avísame de contradicciones.

OBJETIVO, en este orden
1. Informe de arquitectura con las cinco secciones del modelo de Metodologia.md:
   a) servicio y garantías;
   b) arquitectura sin Ray: nodos, procesos, canales y quién asume cada responsabilidad de Ray;
   c) una ficha por componente;
   d) una petición de extremo a extremo, con mensajes, decisiones y cambios de estado;
   e) dos fallos y recuperación: por qué se cubre cualquier par, y un par representativo
      seguido paso a paso.
2. Declaración de uso de IA y README de reproducción.
3. Comparación Ray / nativo, solo con lo ya medido.
4. Ficha de defensa global.

CÓMO TRABAJAR
- Primero un esquema corto del informe, y luego el borrador completo de las cinco
  secciones antes de pulir ninguna.
- Markdown en docs/INFORME.md, diagramas en Mermaid. Debe entenderse sin leer los demás
  documentos.
- Cada garantía indica dónde se implementa, qué invariante la sostiene, qué evidencia la
  respalda y cómo se falsaría.
- Distingue hecho medido, decisión y suposición. Declara lo no probado y las predicciones
  que fallaron.
- No inventes contenido del repo: si necesitas código, pídelo con el comando exacto.
- No se mide nada nuevo hasta tener el informe completo.
- Cuando haya que hacer commit, dame los comandos completos de git add y git commit, e
  indica la ruta exacta de cada archivo.