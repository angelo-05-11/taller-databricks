# Databricks notebook source
# MAGIC %md
# MAGIC # 2.2 · Plata Productos (SCD tipo 2)
# MAGIC
# MAGIC **Qué hace:** limpia los productos, quita duplicados y guarda el historial de precios y demás atributos. Procesa solo los archivos pendientes, en orden y uno por uno. Cuando `marca` llega a bronce, agrega la columna `Marca` a plata.
# MAGIC
# MAGIC **Qué lee:** `bronce.productos` y `plata.control_cargas` (marca de agua).
# MAGIC
# MAGIC **Qué escribe:** `plata.productos` y `plata.control_cargas`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

origen = f"{catalogo}.bronce.productos"
destino = f"{catalogo}.plata.productos"
control = f"{catalogo}.plata.control_cargas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Evolución del esquema: `Marca`
# MAGIC Hasta el día 5 bronce no tiene `marca`. Desde el día 6 sí, y aquí se agrega a plata una sola vez con `ALTER TABLE … ADD COLUMNS`.

# COMMAND ----------

hay_marca = "marca" in spark.table(origen).columns

if hay_marca and "Marca" not in spark.table(destino).columns:
    spark.sql(f"ALTER TABLE {destino} ADD COLUMNS (Marca STRING COMMENT 'Marca del producto; llega desde el día 6' AFTER Precio)")

atributos = ["Nombre", "Categoria", "Precio"] + (["Marca"] if hay_marca else [])
columna_marca = "initcap(nullif(trim(marca), '')) AS Marca," if hay_marca else ""
print(f"Atributos con historial: {atributos}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Archivos pendientes
# MAGIC La marca de agua es la fecha del último archivo procesado. La fecha sale del nombre: `productos_AAAAMMDD.csv`.

# COMMAND ----------

pendientes = [
    fila["_archivo"]
    for fila in spark.sql(f"""
        SELECT DISTINCT _archivo
        FROM {origen}
        WHERE to_date(substring(_archivo, -12, 8), 'yyyyMMdd') >
              (SELECT coalesce(max(FechaArchivo), DATE'1900-01-01') FROM {control} WHERE Tabla = 'productos')
        ORDER BY _archivo
    """).collect()
]
print(f"Archivos pendientes: {pendientes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Limpieza, duplicados y MERGE
# MAGIC Mismo patrón que en clientes (`2.1`). Cambia la regla de calidad: se descartan las filas sin `producto_id` o con precio ≤ 0. El paso de `Marca` de `NULL` a tener dato cuenta como cambio gracias a `<=>`.

# COMMAND ----------

sin_cambios = " AND ".join(f"l.{a} <=> v.{a}" for a in atributos)
lista_atributos = ", ".join(atributos)
valores_atributos = ", ".join(f"o.{a}" for a in atributos)


def procesar(archivo):
    spark.sql(f"""
        WITH limpio AS (
            SELECT
                nullif(trim(producto_id), '')                 AS ProductoId,
                initcap(trim(nombre))                         AS Nombre,
                initcap(trim(categoria))                      AS Categoria,
                try_cast(trim(precio) AS DECIMAL(12,2))       AS Precio,
                {columna_marca}
                try_to_timestamp(trim(fecha_actualizacion))   AS FechaActualizacion
            FROM {origen}
            WHERE _archivo = '{archivo}'
        )
        SELECT *
        FROM limpio
        WHERE ProductoId IS NOT NULL AND Precio > 0
        QUALIFY row_number() OVER (PARTITION BY ProductoId ORDER BY FechaActualizacion DESC) = 1
    """).createOrReplaceTempView("lote_productos")

    # Una fila con fecha anterior a la versión vigente no puede reescribir el historial.
    spark.sql(f"""
        SELECT l.*, v.ProductoId IS NOT NULL AS TieneVigente
        FROM lote_productos l
        LEFT JOIN {destino} v ON v.ProductoId = l.ProductoId AND v.EsActual
        WHERE v.ProductoId IS NULL
           OR (l.FechaActualizacion > v.FechaInicio AND NOT ({sin_cambios}))
    """).createOrReplaceTempView("cambios_productos")

    resultado = spark.sql(f"""
        MERGE INTO {destino} AS d
        USING (
            SELECT ProductoId AS LlaveMerge, * FROM cambios_productos
            UNION ALL
            SELECT NULL AS LlaveMerge, * FROM cambios_productos WHERE TieneVigente
        ) AS o
        ON d.ProductoId = o.LlaveMerge AND d.EsActual
        WHEN MATCHED THEN
            UPDATE SET FechaFin = o.FechaActualizacion, EsActual = false
        WHEN NOT MATCHED THEN
            INSERT (ProductoId, {lista_atributos}, FechaInicio, FechaFin, EsActual)
            VALUES (o.ProductoId, {valores_atributos}, o.FechaActualizacion, NULL, true)
    """).first()

    # El control se escribe al final: si algo falla antes, el archivo sigue pendiente.
    spark.sql(f"""
        INSERT INTO {control}
        SELECT 'productos', '{archivo}', to_date(substring('{archivo}', -12, 8), 'yyyyMMdd'),
               count(*),
               count_if(nullif(trim(producto_id), '') IS NULL
                        OR coalesce(try_cast(trim(precio) AS DECIMAL(12,2)), 0) <= 0),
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
    SELECT count(*) AS Versiones, count_if(EsActual) AS Vigentes, count(DISTINCT ProductoId) AS Productos
    FROM {destino}
"""))
