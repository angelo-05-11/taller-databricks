# Databricks notebook source
# MAGIC %md
# MAGIC # 0 · Configuración del producto Comercial
# MAGIC
# MAGIC **Qué hace:** crea el catálogo, los schemas, el volumen con sus carpetas y las tablas de bronce y plata. Se ejecuta una vez, antes del primer job. Se puede repetir: todo usa `IF NOT EXISTS`.
# MAGIC
# MAGIC **Qué lee:** nada.
# MAGIC
# MAGIC **Qué escribe:**
# MAGIC - Catálogo `comercial` con los schemas `landing`, `bronce`, `plata` y `oro`
# MAGIC - Volumen `landing.archivos` con las carpetas `clientes/`, `productos/` y `ventas/`
# MAGIC - Tablas vacías `bronce.*`, `plata.clientes`, `plata.productos`, `plata.ventas` y `plata.control_cargas`

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Catálogo, schemas y volumen

# COMMAND ----------

# Si el catálogo ya existe (por ejemplo, creado desde la interfaz) no se intenta crear.
if spark.sql(f"SHOW CATALOGS LIKE '{catalogo}'").count() == 0:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Comercial'")

for schema, comentario in {
    "landing": "Archivos tal como llegan",
    "bronce": "El dato como llega, más columnas de control",
    "plata": "Datos limpios, sin duplicados y con historial",
    "oro": "Métricas de negocio",
}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} COMMENT 'Llegada diaria de archivos CSV'")

for carpeta in ["clientes", "productos", "ventas"]:
    dbutils.fs.mkdirs(f"/Volumes/{catalogo}/landing/{volumen}/{carpeta}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tablas de bronce
# MAGIC Todo como texto, con los nombres originales. `productos` se crea **sin** `marca`: esa columna aparece en el día 6 y la agrega `COPY INTO` con `mergeSchema` (schema evolution).

# COMMAND ----------

columnas_bronce = {
    "clientes": ["cliente_id", "nombre", "email", "ciudad", "segmento", "fecha_actualizacion"],
    "productos": ["producto_id", "nombre", "categoria", "precio", "fecha_actualizacion"],
    "ventas": ["venta_id", "fecha_venta", "cliente_id", "producto_id", "cantidad"],
}

for tabla, columnas in columnas_bronce.items():
    definicion = ", ".join(f"{c} STRING" for c in columnas)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalogo}.bronce.{tabla} (
            {definicion},
            _archivo STRING COMMENT 'Nombre del archivo de origen',
            _fecha_ingesta TIMESTAMP COMMENT 'Momento de la carga en bronce'
        )
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tablas de plata
# MAGIC Esquema explícito, PascalCase y `COMMENT` en cada columna. `Marca` no se declara en `plata.productos`: la agrega `2.2.Nb_Plata_Productos_SCD2` cuando llega a bronce.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.plata.clientes (
        ClienteId   STRING NOT NULL  COMMENT 'Llave de negocio del cliente',
        Nombre      STRING           COMMENT 'Nombre completo del cliente',
        Email       STRING           COMMENT 'Correo en minúscula; NULL si no es válido',
        Ciudad      STRING           COMMENT 'Ciudad del cliente en esta versión',
        Segmento    STRING           COMMENT 'Segmento comercial en esta versión',
        FechaInicio TIMESTAMP        COMMENT 'Desde cuándo vale la versión',
        FechaFin    TIMESTAMP        COMMENT 'Inicio de la versión siguiente; NULL si es la vigente',
        EsActual    BOOLEAN          COMMENT 'true solo en la versión vigente'
    ) COMMENT 'Historial de clientes (SCD tipo 2)'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.plata.productos (
        ProductoId  STRING NOT NULL  COMMENT 'Llave de negocio del producto',
        Nombre      STRING           COMMENT 'Nombre del producto',
        Categoria   STRING           COMMENT 'Categoría del producto',
        Precio      DECIMAL(12,2)    COMMENT 'Precio unitario en esta versión',
        FechaInicio TIMESTAMP        COMMENT 'Desde cuándo vale la versión',
        FechaFin    TIMESTAMP        COMMENT 'Inicio de la versión siguiente; NULL si es la vigente',
        EsActual    BOOLEAN          COMMENT 'true solo en la versión vigente'
    ) COMMENT 'Historial de productos (SCD tipo 2)'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.plata.ventas (
        VentaId        STRING NOT NULL  COMMENT 'Llave de negocio de la venta',
        FechaVenta     TIMESTAMP        COMMENT 'Fecha y hora de la venta',
        ClienteId      STRING           COMMENT 'Cliente que compra',
        ProductoId     STRING           COMMENT 'Producto vendido',
        CiudadCliente  STRING           COMMENT 'Ciudad del cliente en la fecha de la venta',
        Cantidad       INT              COMMENT 'Unidades vendidas',
        PrecioUnitario DECIMAL(12,2)    COMMENT 'Precio del producto en la fecha de la venta',
        Monto          DECIMAL(14,2)    COMMENT 'Cantidad por PrecioUnitario'
    ) COMMENT 'Ventas válidas, una fila por venta'
""")

# Marca de agua: qué archivos de bronce ya pasaron a plata.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.plata.control_cargas (
        Tabla            STRING     COMMENT 'Tabla de plata que procesó el archivo',
        Archivo          STRING     COMMENT 'Archivo de origen',
        FechaArchivo     DATE       COMMENT 'Fecha que trae el nombre del archivo; es la marca de agua',
        FilasLeidas      BIGINT     COMMENT 'Filas del archivo en bronce',
        FilasDescartadas BIGINT     COMMENT 'Filas que no cumplen las reglas de calidad',
        FilasInsertadas  BIGINT     COMMENT 'Filas nuevas en plata',
        FechaProceso     TIMESTAMP  COMMENT 'Momento del proceso'
    ) COMMENT 'Archivos ya procesados por plata'
""")

# COMMAND ----------

display(spark.sql(f"""
    SELECT table_schema, table_name, comment
    FROM {catalogo}.information_schema.tables
    WHERE table_schema IN ('bronce', 'plata', 'oro')
    ORDER BY table_schema, table_name
"""))
