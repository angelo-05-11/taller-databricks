# Databricks notebook source
# MAGIC %md
# MAGIC # 8 · Validación del producto Telemetría
# MAGIC
# MAGIC **Qué hace:** compara los resultados con los valores esperados del taller (sección 4.7). Se ejecuta a mano, con los 10 archivos procesados; no forma parte del job.
# MAGIC
# MAGIC **Qué lee:** las tablas de `bronce`, `plata` y `oro`.
# MAGIC
# MAGIC **Qué escribe:** nada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

display(spark.sql(f"""
    WITH por_sensor AS (
        SELECT DispositivoId, count(*) AS Lecturas FROM {catalogo}.plata.lecturas GROUP BY DispositivoId
    ),
    pruebas AS (
        SELECT 1 AS N, 'bronce.lecturas: filas' AS Prueba, 200 AS Esperado, count(*) AS Obtenido FROM {catalogo}.bronce.lecturas
        UNION ALL SELECT 2, 'plata.lecturas: filas', 160, count(*) FROM {catalogo}.plata.lecturas
        UNION ALL SELECT 3, 'plata.lecturas: lecturas únicas', 160, count(DISTINCT LecturaId) FROM {catalogo}.plata.lecturas
        UNION ALL SELECT 4, 'plata.lecturas: sensores con 40 lecturas', 4, count_if(Lecturas = 40) FROM por_sensor
        UNION ALL SELECT 5, 'bronce.lecturas: filas descartadas', 20,
                         count_if(NOT coalesce(try_cast(trim(temperatura) AS DOUBLE) BETWEEN -40 AND 80, false)) FROM {catalogo}.bronce.lecturas
        UNION ALL SELECT 6, 'plata.lecturas: en Alerta', 65, count_if(EstadoTermico = 'Alerta') FROM {catalogo}.plata.lecturas
        UNION ALL SELECT 7, 'oro.ultima_lectura_dispositivo: filas', 4, count(*) FROM {catalogo}.oro.ultima_lectura_dispositivo
        UNION ALL SELECT 8, 'oro.tendencia_lecturas: filas', 160, count(*) FROM {catalogo}.oro.tendencia_lecturas
        UNION ALL SELECT 9, 'oro.resumen_10_minutos: filas', 40, count(*) FROM {catalogo}.oro.resumen_10_minutos
    )
    SELECT Prueba, Esperado, Obtenido, CASE WHEN Esperado = Obtenido THEN 'OK' ELSE 'REVISAR' END AS Estado
    FROM pruebas
    ORDER BY N
"""))
