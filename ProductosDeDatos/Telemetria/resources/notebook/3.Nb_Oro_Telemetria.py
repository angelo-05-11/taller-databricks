# Databricks notebook source
# MAGIC %md
# MAGIC # 3 · Oro Telemetría
# MAGIC
# MAGIC **Qué hace:** recalcula completas las tres tablas de métricas con `CREATE OR REPLACE TABLE … AS SELECT`. Repetirlo da el mismo resultado.
# MAGIC
# MAGIC **Qué lee:** `plata.lecturas`.
# MAGIC
# MAGIC **Qué escribe:** `oro.ultima_lectura_dispositivo`, `oro.tendencia_lecturas` y `oro.resumen_10_minutos`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")


def comentar(tabla, descripcion, columnas):
    """CREATE TABLE AS SELECT no admite COMMENT por columna, así que se agregan después."""
    spark.sql(f"COMMENT ON TABLE {tabla} IS '{descripcion}'")
    for columna, comentario in columnas.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {columna} COMMENT '{comentario}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Última lectura por dispositivo
# MAGIC `ROW_NUMBER()` numera las lecturas de cada sensor de la más reciente a la más antigua, y `QUALIFY` deja solo la primera.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.ultima_lectura_dispositivo AS
    SELECT DispositivoId, LecturaId, FechaLectura, Temperatura, Humedad, EstadoTermico
    FROM {catalogo}.plata.lecturas
    QUALIFY row_number() OVER (PARTITION BY DispositivoId ORDER BY FechaLectura DESC, LecturaId DESC) = 1
""")

comentar(f"{catalogo}.oro.ultima_lectura_dispositivo", "Lectura más reciente de cada sensor", {
    "DispositivoId": "Sensor",
    "LecturaId": "Llave de la última lectura",
    "FechaLectura": "Fecha y hora de la última lectura",
    "Temperatura": "Última temperatura en grados Celsius",
    "Humedad": "Última humedad en porcentaje",
    "EstadoTermico": "Alerta o Normal en la última lectura",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tendencia de lecturas
# MAGIC `LAG` trae la temperatura anterior del mismo sensor. La media móvil toma la lectura actual y las 3 anteriores.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.tendencia_lecturas AS
    WITH con_anterior AS (
        SELECT
            LecturaId, DispositivoId, FechaLectura, Temperatura,
            lag(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId) AS TemperaturaAnterior,
            avg(Temperatura) OVER (
                PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId
                ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
            ) AS Promedio
        FROM {catalogo}.plata.lecturas
    )
    SELECT
        LecturaId, DispositivoId, FechaLectura, Temperatura, TemperaturaAnterior,
        round(Temperatura - TemperaturaAnterior, 2) AS Cambio,
        round(Promedio, 2)                          AS MediaMovil4
    FROM con_anterior
""")

comentar(f"{catalogo}.oro.tendencia_lecturas", "Evolución de la temperatura por sensor", {
    "LecturaId": "Llave de la lectura",
    "DispositivoId": "Sensor",
    "FechaLectura": "Fecha y hora de la lectura",
    "Temperatura": "Temperatura en grados Celsius",
    "TemperaturaAnterior": "Temperatura de la lectura anterior del sensor; NULL en la primera",
    "Cambio": "Diferencia con la lectura anterior",
    "MediaMovil4": "Promedio de las últimas 4 lecturas del sensor",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen cada 10 minutos
# MAGIC `window(FechaLectura, '10 minutes')` agrupa las lecturas en bloques de tiempo.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {catalogo}.oro.resumen_10_minutos AS
    WITH por_bloque AS (
        SELECT
            DispositivoId,
            window(FechaLectura, '10 minutes')   AS Bloque,
            count(*)                             AS Lecturas,
            round(avg(Temperatura), 2)           AS TemperaturaPromedio,
            max(Temperatura)                     AS TemperaturaMaxima,
            count_if(EstadoTermico = 'Alerta')   AS LecturasEnAlerta
        FROM {catalogo}.plata.lecturas
        GROUP BY DispositivoId, window(FechaLectura, '10 minutes')
    )
    SELECT
        DispositivoId,
        Bloque.start AS InicioBloque,
        Bloque.end   AS FinBloque,
        Lecturas, TemperaturaPromedio, TemperaturaMaxima, LecturasEnAlerta
    FROM por_bloque
""")

comentar(f"{catalogo}.oro.resumen_10_minutos", "Métricas por sensor y bloque de 10 minutos", {
    "DispositivoId": "Sensor",
    "InicioBloque": "Inicio del bloque, incluido",
    "FinBloque": "Fin del bloque, no incluido",
    "Lecturas": "Número de lecturas del bloque",
    "TemperaturaPromedio": "Temperatura promedio del bloque",
    "TemperaturaMaxima": "Temperatura máxima del bloque",
    "LecturasEnAlerta": "Lecturas por encima de 30 °C",
})

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {catalogo}.oro.ultima_lectura_dispositivo ORDER BY DispositivoId"))
