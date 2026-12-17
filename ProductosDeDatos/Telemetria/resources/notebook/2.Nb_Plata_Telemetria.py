# Databricks notebook source
# MAGIC %md
# MAGIC # 2 · Plata Telemetría
# MAGIC
# MAGIC **Qué hace:** lee bronce como stream y, en cada micro-batch, limpia las lecturas, descarta las inválidas, quita duplicados y calcula `EstadoTermico`.
# MAGIC
# MAGIC **Qué lee:** `bronce.lecturas`.
# MAGIC
# MAGIC **Qué escribe:** `plata.lecturas` y el checkpoint `plata_lecturas`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")
destino = f"{catalogo}.plata.lecturas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Función por micro-batch
# MAGIC - Se descarta la temperatura vacía o fuera de −40 a 80 °C.
# MAGIC - `QUALIFY` deja una fila por `LecturaId` **dentro** del micro-batch.
# MAGIC - `MERGE … WHEN NOT MATCHED` evita repetir una lectura reenviada en **otro** archivo.

# COMMAND ----------

def guardar_lecturas(lote, lote_id):
    lote.createOrReplaceTempView("lote_lecturas")
    # En foreachBatch se usa la sesión del micro-batch: ahí vive la vista temporal.
    lote.sparkSession.sql(f"""
        MERGE INTO {destino} AS d
        USING (
            WITH limpio AS (
                SELECT
                    nullif(trim(lectura_id), '')          AS LecturaId,
                    lower(trim(dispositivo_id))           AS DispositivoId,
                    try_to_timestamp(trim(fecha_lectura)) AS FechaLectura,
                    try_cast(trim(temperatura) AS DOUBLE) AS Temperatura,
                    try_cast(trim(humedad) AS DOUBLE)     AS Humedad
                FROM lote_lecturas
            )
            SELECT *, CASE WHEN Temperatura > 30 THEN 'Alerta' ELSE 'Normal' END AS EstadoTermico
            FROM limpio
            WHERE LecturaId IS NOT NULL AND Temperatura BETWEEN -40 AND 80
            QUALIFY row_number() OVER (PARTITION BY LecturaId ORDER BY FechaLectura DESC) = 1
        ) AS o
        ON d.LecturaId = o.LecturaId
        WHEN NOT MATCHED THEN
            INSERT (LecturaId, DispositivoId, FechaLectura, Temperatura, Humedad, EstadoTermico)
            VALUES (o.LecturaId, o.DispositivoId, o.FechaLectura, o.Temperatura, o.Humedad, o.EstadoTermico)
    """)

# COMMAND ----------

(
    spark.readStream.table(f"{catalogo}.bronce.lecturas")
    .writeStream
    .foreachBatch(guardar_lecturas)
    .option("checkpointLocation", f"/Volumes/{catalogo}/bronce/checkpoints/plata_lecturas")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

# COMMAND ----------

display(spark.sql(f"""
    SELECT DispositivoId, count(*) AS Lecturas, count_if(EstadoTermico = 'Alerta') AS EnAlerta
    FROM {destino}
    GROUP BY DispositivoId
    ORDER BY DispositivoId
"""))
