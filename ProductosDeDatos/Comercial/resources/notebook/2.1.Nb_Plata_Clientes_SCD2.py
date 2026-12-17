# Databricks notebook source
# MAGIC %md
# MAGIC # 2.1 · Plata Clientes (SCD tipo 2)
# MAGIC
# MAGIC **Qué hace:** limpia los clientes, quita duplicados y guarda el historial de cambios. Procesa solo los archivos pendientes, en orden y uno por uno.
# MAGIC
# MAGIC **Qué lee:** `bronce.clientes` y `plata.control_cargas` (marca de agua).
# MAGIC
# MAGIC **Qué escribe:** `plata.clientes` y `plata.control_cargas`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

origen = f"{catalogo}.bronce.clientes"
destino = f"{catalogo}.plata.clientes"
control = f"{catalogo}.plata.control_cargas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Archivos pendientes
# MAGIC La marca de agua es la fecha del último archivo procesado. La fecha sale del nombre: `clientes_AAAAMMDD.csv`.

# COMMAND ----------

pendientes = [
    fila["_archivo"]
    for fila in spark.sql(f"""
        SELECT DISTINCT _archivo
        FROM {origen}
        WHERE to_date(substring(_archivo, -12, 8), 'yyyyMMdd') >
              (SELECT coalesce(max(FechaArchivo), DATE'1900-01-01') FROM {control} WHERE Tabla = 'clientes')
        ORDER BY _archivo
    """).collect()
]
print(f"Archivos pendientes: {pendientes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Limpieza, duplicados y MERGE
# MAGIC 1. **`lote`**: filas limpias de un día. Se descartan las que no tienen `cliente_id`; por cliente queda la de `fecha_actualizacion` más reciente.
# MAGIC 2. **`cambios`**: clientes nuevos, o con algún atributo distinto al de su versión vigente. Se compara con `<=>`, que trata bien los `NULL`.
# MAGIC 3. **`MERGE`** con fuente duplicada: cada cliente que cambia entra dos veces, una con su llave para **cerrar** la versión vigente y otra con la llave en `NULL` para **insertar** la nueva.

# COMMAND ----------

def procesar(archivo):
    spark.sql(f"""
        WITH limpio AS (
            SELECT
                nullif(trim(cliente_id), '')                                  AS ClienteId,
                initcap(trim(nombre))                                         AS Nombre,
                CASE WHEN email LIKE '%@%' THEN lower(trim(email)) END         AS Email,
                initcap(trim(ciudad))                                         AS Ciudad,
                initcap(trim(segmento))                                       AS Segmento,
                try_to_timestamp(trim(fecha_actualizacion))                   AS FechaActualizacion
            FROM {origen}
            WHERE _archivo = '{archivo}'
        )
        SELECT *
        FROM limpio
        WHERE ClienteId IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY ClienteId ORDER BY FechaActualizacion DESC) = 1
    """).createOrReplaceTempView("lote_clientes")

    # Una fila con fecha anterior a la versión vigente no puede reescribir el historial.
    spark.sql(f"""
        SELECT l.*, v.ClienteId IS NOT NULL AS TieneVigente
        FROM lote_clientes l
        LEFT JOIN {destino} v ON v.ClienteId = l.ClienteId AND v.EsActual
        WHERE v.ClienteId IS NULL
           OR (l.FechaActualizacion > v.FechaInicio
               AND NOT (l.Nombre   <=> v.Nombre
                    AND l.Email    <=> v.Email
                    AND l.Ciudad   <=> v.Ciudad
                    AND l.Segmento <=> v.Segmento))
    """).createOrReplaceTempView("cambios_clientes")

    resultado = spark.sql(f"""
        MERGE INTO {destino} AS d
        USING (
            SELECT ClienteId AS LlaveMerge, * FROM cambios_clientes
            UNION ALL
            SELECT NULL AS LlaveMerge, * FROM cambios_clientes WHERE TieneVigente
        ) AS o
        ON d.ClienteId = o.LlaveMerge AND d.EsActual
        WHEN MATCHED THEN
            UPDATE SET FechaFin = o.FechaActualizacion, EsActual = false
        WHEN NOT MATCHED THEN
            INSERT (ClienteId, Nombre, Email, Ciudad, Segmento, FechaInicio, FechaFin, EsActual)
            VALUES (o.ClienteId, o.Nombre, o.Email, o.Ciudad, o.Segmento, o.FechaActualizacion, NULL, true)
    """).first()

    # El control se escribe al final: si algo falla antes, el archivo sigue pendiente.
    spark.sql(f"""
        INSERT INTO {control}
        SELECT 'clientes', '{archivo}', to_date(substring('{archivo}', -12, 8), 'yyyyMMdd'),
               count(*),
               count_if(nullif(trim(cliente_id), '') IS NULL),
               {resultado["num_inserted_rows"]},
               current_timestamp()
        FROM {origen}
        WHERE _archivo = '{archivo}'
    """)
    print(f"{archivo}: {resultado['num_inserted_rows']} versiones nuevas, {resultado['num_updated_rows']} cerradas")


for archivo in pendientes:
    procesar(archivo)

# COMMAND ----------

display(spark.sql(f"""
    SELECT count(*) AS Versiones, count_if(EsActual) AS Vigentes, count(DISTINCT ClienteId) AS Clientes
    FROM {destino}
"""))
