# Databricks notebook source
# MAGIC %md
# MAGIC # 0 · Configuración del producto Telemetría
# MAGIC
# MAGIC **Qué hace:** crea el catálogo, los schemas, los volúmenes y las tablas de bronce y plata. Se ejecuta una vez, antes del primer job. Se puede repetir: todo usa `IF NOT EXISTS`.
# MAGIC
# MAGIC **Qué lee:** nada.
# MAGIC
# MAGIC **Qué escribe:**
# MAGIC - Catálogo `telemetria` con los schemas `landing`, `bronce`, `plata` y `oro`
# MAGIC - Volúmenes `landing.eventos` (llegada de archivos) y `bronce.checkpoints` (avance de cada stream)
# MAGIC - Tablas vacías `bronce.lecturas` y `plata.lecturas`

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")

# COMMAND ----------

# Si el catálogo ya existe (por ejemplo, creado desde la interfaz) no se intenta crear.
if spark.sql(f"SHOW CATALOGS LIKE '{catalogo}'").count() == 0:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Telemetría'")

for schema, comentario in {
    "landing": "Archivos tal como llegan",
    "bronce": "El dato como llega, más columnas de control",
    "plata": "Lecturas limpias y sin duplicados",
    "oro": "Métricas por dispositivo",
}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} COMMENT 'Llegada de archivos de lecturas'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronce.checkpoints COMMENT 'Avance de cada stream'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tablas
# MAGIC Bronce guarda todo como texto. Plata tiene tipos definidos: el *schema enforcement* de Delta rechaza cualquier escritura que no coincida.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.bronce.lecturas (
        lectura_id     STRING,
        dispositivo_id STRING,
        fecha_lectura  STRING,
        temperatura    STRING,
        humedad        STRING,
        _archivo       STRING    COMMENT 'Nombre del archivo de origen',
        _fecha_ingesta TIMESTAMP COMMENT 'Momento de la carga en bronce'
    ) COMMENT 'Lecturas tal como llegan'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.plata.lecturas (
        LecturaId     STRING NOT NULL  COMMENT 'Llave de negocio de la lectura',
        DispositivoId STRING           COMMENT 'Sensor que tomó la lectura',
        FechaLectura  TIMESTAMP        COMMENT 'Fecha y hora de la lectura',
        Temperatura   DOUBLE           COMMENT 'Temperatura en grados Celsius, entre -40 y 80',
        Humedad       DOUBLE           COMMENT 'Humedad relativa en porcentaje',
        EstadoTermico STRING           COMMENT 'Alerta si la temperatura pasa de 30 °C; si no, Normal'
    ) COMMENT 'Lecturas válidas, una fila por lectura'
""")

# COMMAND ----------

display(spark.sql(f"""
    SELECT table_schema, table_name, comment
    FROM {catalogo}.information_schema.tables
    WHERE table_schema IN ('bronce', 'plata', 'oro')
    ORDER BY table_schema, table_name
"""))
