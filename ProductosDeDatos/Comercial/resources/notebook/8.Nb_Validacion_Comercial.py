# Databricks notebook source
# MAGIC %md
# MAGIC # 8 · Validación del producto Comercial
# MAGIC
# MAGIC **Qué hace:** compara los resultados con los valores esperados del taller (sección 3.8). Se ejecuta a mano, con los 10 días cargados; no forma parte del job.
# MAGIC
# MAGIC **Qué lee:** las tablas de `bronce`, `plata` y `oro`.
# MAGIC
# MAGIC **Qué escribe:** nada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conteos y totales

# COMMAND ----------

display(spark.sql(f"""
    WITH pruebas AS (
        SELECT 1 AS N, 'bronce.clientes: filas' AS Prueba, '100' AS Esperado, CAST(count(*) AS STRING) AS Obtenido FROM {catalogo}.bronce.clientes
        UNION ALL SELECT 2, 'bronce.productos: filas', '100', CAST(count(*) AS STRING) FROM {catalogo}.bronce.productos
        UNION ALL SELECT 3, 'bronce.ventas: filas', '100', CAST(count(*) AS STRING) FROM {catalogo}.bronce.ventas
        UNION ALL SELECT 4, 'plata.clientes: versiones / vigentes', '64 / 37', concat(count(*), ' / ', count_if(EsActual)) FROM {catalogo}.plata.clientes
        UNION ALL SELECT 5, 'plata.productos: versiones / vigentes', '47 / 19', concat(count(*), ' / ', count_if(EsActual)) FROM {catalogo}.plata.productos
        UNION ALL SELECT 6, 'plata.ventas: ventas / monto', '70 / 3530000', concat(count(*), ' / ', CAST(sum(Monto) AS BIGINT)) FROM {catalogo}.plata.ventas
        UNION ALL SELECT 7, 'clientes: filas descartadas', '9', CAST(sum(FilasDescartadas) AS STRING) FROM {catalogo}.plata.control_cargas WHERE Tabla = 'clientes'
        UNION ALL SELECT 8, 'productos: filas descartadas', '9', CAST(sum(FilasDescartadas) AS STRING) FROM {catalogo}.plata.control_cargas WHERE Tabla = 'productos'
        UNION ALL SELECT 9, 'ventas: filas descartadas', '20', CAST(sum(FilasDescartadas) AS STRING) FROM {catalogo}.plata.control_cargas WHERE Tabla = 'ventas'
        UNION ALL SELECT 10, 'oro.ventas_diarias: días / mín. y máx. de ventas por día', '10 / 7 - 7', concat(count(*), ' / ', min(NumeroVentas), ' - ', max(NumeroVentas)) FROM {catalogo}.oro.ventas_diarias
        UNION ALL SELECT 11, 'oro.ranking_productos: puesto 1', 'Leche Entera 6 U (538200)', max(concat(Nombre, ' (', CAST(Monto AS BIGINT), ')')) FROM {catalogo}.oro.ranking_productos WHERE Puesto = 1
        UNION ALL SELECT 12, 'oro.ranking_productos: puesto 2', 'Café Molido 500 G (510300)', max(concat(Nombre, ' (', CAST(Monto AS BIGINT), ')')) FROM {catalogo}.oro.ranking_productos WHERE Puesto = 2
        UNION ALL SELECT 13, 'oro.ranking_productos: puesto 3', 'Aceite De Oliva 1 L (492000)', max(concat(Nombre, ' (', CAST(Monto AS BIGINT), ')')) FROM {catalogo}.oro.ranking_productos WHERE Puesto = 3
        UNION ALL SELECT 14, 'oro.ventas_por_ciudad: ciudad con más ventas', 'Cartagena', max_by(Ciudad, Monto) FROM {catalogo}.oro.ventas_por_ciudad
    )
    SELECT Prueba, Esperado, Obtenido, CASE WHEN Esperado <=> Obtenido THEN 'OK' ELSE 'REVISAR' END AS Estado
    FROM pruebas
    ORDER BY N
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Monto por día

# COMMAND ----------

display(spark.sql(f"""
    WITH esperado AS (
        SELECT * FROM VALUES
            (DATE'2026-11-01', 26, 437900), (DATE'2026-11-02', 24, 436300),
            (DATE'2026-11-03', 19, 263500), (DATE'2026-11-04', 24, 344400),
            (DATE'2026-11-05', 19, 289900), (DATE'2026-11-06', 22, 317700),
            (DATE'2026-11-07', 21, 503400), (DATE'2026-11-08', 19, 328600),
            (DATE'2026-11-09', 19, 405700), (DATE'2026-11-10', 14, 202600)
        AS t(Fecha, UnidadesEsperadas, MontoEsperado)
    )
    SELECT e.Fecha, d.NumeroVentas, e.UnidadesEsperadas, d.Unidades, e.MontoEsperado, d.MontoTotal, d.MontoAcumulado,
           CASE WHEN d.NumeroVentas = 7 AND d.Unidades = e.UnidadesEsperadas AND d.MontoTotal = e.MontoEsperado
                THEN 'OK' ELSE 'REVISAR' END AS Estado
    FROM esperado e
    LEFT JOIN {catalogo}.oro.ventas_diarias d ON d.Fecha = e.Fecha
    ORDER BY e.Fecha
"""))
