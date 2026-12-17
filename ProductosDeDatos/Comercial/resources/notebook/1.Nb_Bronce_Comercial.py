# Databricks notebook source
# MAGIC %md
# MAGIC # 1 · Bronce Comercial
# MAGIC
# MAGIC **Qué hace:** carga los archivos nuevos del volumen con `COPY INTO`, que recuerda los que ya cargó. Si se ejecuta dos veces, la segunda no carga nada.
# MAGIC
# MAGIC **Qué lee:** `/Volumes/<catalogo>/landing/<volumen>/` (`clientes/`, `productos/`, `ventas/`).
# MAGIC
# MAGIC **Qué escribe:** `bronce.clientes`, `bronce.productos`, `bronce.ventas`, y el task value `archivos_cargados`, que usa la tarea If/else del job.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
ruta_base = f"/Volumes/{catalogo}/landing/{volumen}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## COPY INTO
# MAGIC `mergeSchema` en `FORMAT_OPTIONS` une los encabezados de los archivos; en `COPY_OPTIONS` permite que la tabla gane columnas. Así entra `marca` desde el día 6, y las filas anteriores quedan en `NULL`.

# COMMAND ----------

def contar_archivos(tabla):
    return spark.sql(f"SELECT count(DISTINCT _archivo) AS n FROM {catalogo}.bronce.{tabla}").first()["n"]


def cargar(tabla):
    """Carga los archivos nuevos de una carpeta y devuelve cuántos entraron."""
    ruta = f"{ruta_base}/{tabla}/"
    if not dbutils.fs.ls(ruta):  # COPY INTO falla si la carpeta nunca ha tenido archivos
        return 0

    antes = contar_archivos(tabla)
    spark.sql(f"""
        COPY INTO {catalogo}.bronce.{tabla}
        FROM (
            SELECT *, _metadata.file_name AS _archivo, current_timestamp() AS _fecha_ingesta
            FROM '{ruta}'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """)
    return contar_archivos(tabla) - antes

# COMMAND ----------

cargados = {tabla: cargar(tabla) for tabla in ["clientes", "productos", "ventas"]}
archivos_cargados = sum(cargados.values())

print(f"Archivos nuevos por tabla: {cargados}")
dbutils.jobs.taskValues.set(key="archivos_cargados", value=archivos_cargados)

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'clientes' AS Tabla, count(*) AS Filas, count(DISTINCT _archivo) AS Archivos FROM {catalogo}.bronce.clientes
    UNION ALL
    SELECT 'productos', count(*), count(DISTINCT _archivo) FROM {catalogo}.bronce.productos
    UNION ALL
    SELECT 'ventas', count(*), count(DISTINCT _archivo) FROM {catalogo}.bronce.ventas
"""))
