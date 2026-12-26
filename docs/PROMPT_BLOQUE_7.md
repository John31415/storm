BLOQUE 7 — Informe de arquitectura y cierre (Fase 2 de STORM)

CONTEXTO
Bloques 1 a 6 cerrados en `native-go-runtime`. CONTEXTO_FASE2.md manda sobre este prompt. Informe de arquitectura:
**1 de enero de 2027, 23:59 UTC−04:00**. Límite interno del bloque: 31 de diciembre. El sandbox puede no tener Docker.

OBJETIVO, en este orden (el informe es lo primero; no se mide nada nuevo hasta tener un borrador completo)
1. Informe de arquitectura según el modelo de Metodologia.md: servicio y garantías; arquitectura sin Ray (nodos,
   procesos, canales, quién asume cada responsabilidad de Ray); ficha por componente; una petición de extremo a
   extremo; dos fallos y recuperación, con un par representativo seguido paso a paso. Diagramas Mermaid.
2. Declaración de uso de IA del repo y README de reproducción.
3. Comparación Ray / nativo solo con lo ya medido; lo demás, declarado.
4. Ficha de defensa global (invariantes, dónde vive cada garantía, predicciones).
5. Si sobra tiempo: ventana de arranque en frío, con predicción escrita antes.

REGLAS
Ninguna afirmación sin dónde se implementa, qué invariante la sostiene y qué evidencia la respalda o falsaría.
Distinguir hecho, decisión y suposición. Declarar lo no probado. No inventar contenido del repo: pedirlo.

ADJUNTAR
Del proyecto: CONTEXTO_FASE2, DECISIONES (actualizado), PROTOCOLO, Orientacion, Metodologia.
En el chat: FASE1.md, EXPERIMENTOS_FASE_1.md, RAFT.md, WORKERS.md, STORE.md, API_REMOTA.md, PARTICION.md,
PRUEBAS.md, FICHA_BLOQUE_5.md, FICHA_BLOQUE_6.md, RESUMEN_BLOQUE_6.md, EXPERIMENTOS_BLOQUE_6.md y
REPO_MAP (regenerado).
