# Databricks notebook source
# MAGIC %md
# MAGIC # 3 · Oro Comercial
# MAGIC
# MAGIC **Qué hace:** recalcula completas las cuatro tablas de métricas con `CREATE OR REPLACE TABLE … AS SELECT`. Repetirlo da el mismo resultado.
# MAGIC
# MAGIC **Qué lee:** `plata.ventas`, `plata.clientes` y `plata.productos`.
# MAGIC
# MAGIC **Qué escribe:** `oro.ventas_diarias`, `oro.ventas_por_ciudad`, `oro.ranking_productos` y `oro.clientes_top`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")


def comentar(tabla, descripcion, columnas):
    """CREATE TABLE AS SELECT no admite COMMENT por columna, así que se agregan después."""
    spark.sql(f"COMMENT ON TABLE {tabla} IS '{descripcion}'")
    for columna, comentario in columnas.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {columna} COMMENT '{comentario}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ventas diarias
# MAGIC Monto acumulado con `SUM(...) OVER (ORDER BY Fecha)`.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.ventas_diarias AS
    WITH por_dia AS (
        SELECT
            CAST(FechaVenta AS DATE) AS Fecha,
            count(*)                 AS NumeroVentas,
            sum(Cantidad)            AS Unidades,
            sum(Monto)               AS MontoTotal,
            round(avg(Monto), 2)     AS TicketPromedio
        FROM {catalogo}.plata.ventas
        GROUP BY CAST(FechaVenta AS DATE)
    )
    SELECT *, sum(MontoTotal) OVER (ORDER BY Fecha) AS MontoAcumulado
    FROM por_dia
""")

comentar(f"{catalogo}.oro.ventas_diarias", "Métricas de venta por día", {
    "Fecha": "Día de la venta",
    "NumeroVentas": "Número de ventas del día",
    "Unidades": "Unidades vendidas en el día",
    "MontoTotal": "Monto vendido en el día",
    "TicketPromedio": "Monto promedio por venta",
    "MontoAcumulado": "Monto acumulado desde el primer día",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ventas por ciudad
# MAGIC Cada venta se une con la versión del cliente vigente en su fecha: si el cliente se mudó después, la venta se queda en la ciudad de entonces. La participación usa `SUM(...) OVER ()`.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.ventas_por_ciudad AS
    SELECT
        c.Ciudad,
        count(*)     AS NumeroVentas,
        sum(v.Monto) AS Monto,
        round(100 * sum(v.Monto) / sum(sum(v.Monto)) OVER (), 2) AS ParticipacionPct
    FROM {catalogo}.plata.ventas v
    INNER JOIN {catalogo}.plata.clientes c
        ON c.ClienteId = v.ClienteId
       AND c.FechaInicio <= v.FechaVenta
       AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
    GROUP BY c.Ciudad
""")

comentar(f"{catalogo}.oro.ventas_por_ciudad", "Ventas por ciudad del cliente en la fecha de la venta", {
    "Ciudad": "Ciudad del cliente en la fecha de la venta",
    "NumeroVentas": "Número de ventas de la ciudad",
    "Monto": "Monto vendido en la ciudad",
    "ParticipacionPct": "Porcentaje del monto total",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ranking de productos
# MAGIC Puesto con `DENSE_RANK()`. El nombre es el de la versión vigente.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.ranking_productos AS
    WITH por_producto AS (
        SELECT ProductoId, sum(Cantidad) AS Unidades, sum(Monto) AS Monto
        FROM {catalogo}.plata.ventas
        GROUP BY ProductoId
    )
    SELECT
        dense_rank() OVER (ORDER BY v.Monto DESC) AS Puesto,
        v.ProductoId, p.Nombre, p.Categoria, v.Unidades, v.Monto
    FROM por_producto v
    INNER JOIN {catalogo}.plata.productos p ON p.ProductoId = v.ProductoId AND p.EsActual
""")

comentar(f"{catalogo}.oro.ranking_productos", "Productos ordenados por monto vendido", {
    "Puesto": "Puesto por monto; 1 es el más vendido",
    "ProductoId": "Llave de negocio del producto",
    "Nombre": "Nombre vigente del producto",
    "Categoria": "Categoría vigente del producto",
    "Unidades": "Unidades vendidas",
    "Monto": "Monto vendido",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mejores clientes por ciudad
# MAGIC Clientes con al menos una compra, con los datos de su versión vigente. El puesto dentro de la ciudad usa `ROW_NUMBER()`; `ClienteId` desempata para que el resultado sea siempre el mismo.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.clientes_top AS
    WITH por_cliente AS (
        SELECT ClienteId, count(*) AS Compras, sum(Monto) AS Monto
        FROM {catalogo}.plata.ventas
        GROUP BY ClienteId
    )
    SELECT
        c.Ciudad,
        row_number() OVER (PARTITION BY c.Ciudad ORDER BY v.Monto DESC, v.ClienteId) AS PuestoCiudad,
        v.ClienteId, c.Nombre, c.Segmento, v.Compras, v.Monto
    FROM por_cliente v
    INNER JOIN {catalogo}.plata.clientes c ON c.ClienteId = v.ClienteId AND c.EsActual
""")

comentar(f"{catalogo}.oro.clientes_top", "Clientes ordenados por monto dentro de su ciudad vigente", {
    "Ciudad": "Ciudad vigente del cliente",
    "PuestoCiudad": "Puesto del cliente dentro de su ciudad",
    "ClienteId": "Llave de negocio del cliente",
    "Nombre": "Nombre vigente del cliente",
    "Segmento": "Segmento vigente del cliente",
    "Compras": "Número de compras",
    "Monto": "Monto comprado",
})

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {catalogo}.oro.ventas_diarias ORDER BY Fecha"))
