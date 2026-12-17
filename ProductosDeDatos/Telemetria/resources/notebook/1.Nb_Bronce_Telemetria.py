# Databricks notebook source
# MAGIC %md
# MAGIC # 1 · Bronce Telemetría
# MAGIC
# MAGIC **Qué hace:** lee el volumen como un stream de archivos, procesa los nuevos y termina (`availableNow`). El checkpoint recuerda qué archivos ya leyó, así que cada uno entra una sola vez.
# MAGIC
# MAGIC **Qué lee:** `/Volumes/<catalogo>/landing/<volumen>/lecturas_NNN.csv`.
# MAGIC
# MAGIC **Qué escribe:** `bronce.lecturas` y el checkpoint `bronce_lecturas`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")

# COMMAND ----------

lecturas_schema = StructType([
    StructField("lectura_id", StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura", StringType(), nullable=True),
    StructField("temperatura", StringType(), nullable=True),
    StructField("humedad", StringType(), nullable=True),
])

(
    spark.readStream.format("csv")
    .option("header", "true")
    .schema(lecturas_schema)
    .load(f"/Volumes/{catalogo}/landing/{volumen}/")
    .withColumn("_archivo", F.col("_metadata.file_name"))
    .withColumn("_fecha_ingesta", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", f"/Volumes/{catalogo}/bronce/checkpoints/bronce_lecturas")
    .trigger(availableNow=True)
    .toTable(f"{catalogo}.bronce.lecturas")
    .awaitTermination()
)

# COMMAND ----------

display(spark.sql(f"""
    SELECT _archivo, count(*) AS Filas, max(_fecha_ingesta) AS FechaIngesta
    FROM {catalogo}.bronce.lecturas
    GROUP BY _archivo
    ORDER BY _archivo
"""))
