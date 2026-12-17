# Databricks notebook source
# MAGIC %md
# MAGIC # 2.3 · Plata Ventas
# MAGIC
# MAGIC **Qué hace:** limpia las ventas y une cada una con la versión del cliente y del producto **vigente en la fecha de la venta**. Así usa la ciudad y el precio de ese día, no los de hoy. Una venta reenviada no se duplica.
# MAGIC
# MAGIC **Qué lee:** `bronce.ventas`, `plata.clientes`, `plata.productos` y `plata.control_cargas` (marca de agua).
# MAGIC
# MAGIC **Qué escribe:** `plata.ventas` y `plata.control_cargas`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

origen = f"{catalogo}.bronce.ventas"
destino = f"{catalogo}.plata.ventas"
clientes = f"{catalogo}.plata.clientes"
productos = f"{catalogo}.plata.productos"
control = f"{catalogo}.plata.control_cargas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Archivos pendientes

# COMMAND ----------

pendientes = [
    fila["_archivo"]
    for fila in spark.sql(f"""
        SELECT DISTINCT _archivo
        FROM {origen}
        WHERE to_date(substring(_archivo, -12, 8), 'yyyyMMdd') >
              (SELECT coalesce(max(FechaArchivo), DATE'1900-01-01') FROM {control} WHERE Tabla = 'ventas')
        ORDER BY _archivo
    """).collect()
]
print(f"Archivos pendientes: {pendientes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Limpieza, versión vigente y MERGE
# MAGIC - Los `INNER JOIN` descartan las ventas cuyo cliente o producto no existía en la fecha de la venta.
# MAGIC - `QUALIFY` deja una fila por `VentaId` dentro del archivo.
# MAGIC - `MERGE … WHEN NOT MATCHED` evita insertar una venta que llegó en un archivo anterior.

# COMMAND ----------

def procesar(archivo):
    spark.sql(f"""
        WITH limpio AS (
            SELECT
                nullif(trim(venta_id), '')          AS VentaId,
                try_to_timestamp(trim(fecha_venta)) AS FechaVenta,
                trim(cliente_id)                    AS ClienteId,
                trim(producto_id)                   AS ProductoId,
                try_cast(trim(cantidad) AS INT)     AS Cantidad
            FROM {origen}
            WHERE _archivo = '{archivo}'
        )
        SELECT
            l.VentaId, l.FechaVenta, l.ClienteId, l.ProductoId,
            c.Ciudad                                    AS CiudadCliente,
            l.Cantidad,
            p.Precio                                    AS PrecioUnitario,
            CAST(l.Cantidad * p.Precio AS DECIMAL(14,2)) AS Monto
        FROM limpio l
        INNER JOIN {clientes} c
            ON c.ClienteId = l.ClienteId
           AND c.FechaInicio <= l.FechaVenta
           AND (c.FechaFin IS NULL OR l.FechaVenta < c.FechaFin)
        INNER JOIN {productos} p
            ON p.ProductoId = l.ProductoId
           AND p.FechaInicio <= l.FechaVenta
           AND (p.FechaFin IS NULL OR l.FechaVenta < p.FechaFin)
        WHERE l.VentaId IS NOT NULL AND l.Cantidad > 0
    """).createOrReplaceTempView("ventas_validas")

    resultado = spark.sql(f"""
        MERGE INTO {destino} AS d
        USING (
            SELECT *
            FROM ventas_validas
            QUALIFY row_number() OVER (PARTITION BY VentaId ORDER BY FechaVenta DESC) = 1
        ) AS o
        ON d.VentaId = o.VentaId
        WHEN NOT MATCHED THEN
            INSERT (VentaId, FechaVenta, ClienteId, ProductoId, CiudadCliente, Cantidad, PrecioUnitario, Monto)
            VALUES (o.VentaId, o.FechaVenta, o.ClienteId, o.ProductoId, o.CiudadCliente, o.Cantidad, o.PrecioUnitario, o.Monto)
    """).first()

    # Descartadas = leídas menos válidas. Un reenvío es válido: no se descarta, solo no se vuelve a insertar.
    spark.sql(f"""
        INSERT INTO {control}
        SELECT 'ventas', '{archivo}', to_date(substring('{archivo}', -12, 8), 'yyyyMMdd'),
               count(*),
               count(*) - (SELECT count(*) FROM ventas_validas),
               {resultado["num_inserted_rows"]},
               current_timestamp()
        FROM {origen}
        WHERE _archivo = '{archivo}'
    """)
    print(f"{archivo}: {resultado['num_inserted_rows']} ventas nuevas")


for archivo in pendientes:
    procesar(archivo)

# COMMAND ----------

display(spark.sql(f"SELECT count(*) AS Ventas, sum(Cantidad) AS Unidades, sum(Monto) AS MontoTotal FROM {destino}"))
