# Databricks notebook source
# MAGIC %md
# MAGIC # 9 · Reiniciar el producto Comercial
# MAGIC
# MAGIC **Qué hace:** borra el avance para volver a empezar y recrea las tablas vacías con `0.Nb_Configuracion`. **No se puede deshacer**: solo actúa con `confirmar = SI`.
# MAGIC
# MAGIC | `alcance` | Qué borra | Cómo seguir |
# MAGIC |---|---|---|
# MAGIC | `plata_oro` | Tablas de plata y oro | Ejecutar a mano `2.1`, `2.2`, `2.3` y `3`: el job no llega a plata si no hay archivos nuevos |
# MAGIC | `tablas` | Lo anterior y bronce | Ejecutar el job: `COPY INTO` vuelve a cargar los archivos del volumen |
# MAGIC | `todo` | Lo anterior y los archivos del volumen | Subir los archivos desde el día 1 |
# MAGIC
# MAGIC **Qué lee:** nada.
# MAGIC
# MAGIC **Qué escribe:** elimina y recrea las tablas del catálogo según el alcance.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")
dbutils.widgets.dropdown("alcance", "plata_oro", ["plata_oro", "tablas", "todo"], "Alcance")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
alcance = dbutils.widgets.get("alcance")

# COMMAND ----------

if dbutils.widgets.get("confirmar") != "SI":
    dbutils.notebook.exit("No se borró nada: falta confirmar = SI")

# COMMAND ----------

tablas = [
    "plata.clientes", "plata.productos", "plata.ventas", "plata.control_cargas",
    "oro.ventas_diarias", "oro.ventas_por_ciudad", "oro.ranking_productos", "oro.clientes_top",
]
if alcance in ("tablas", "todo"):
    tablas += ["bronce.clientes", "bronce.productos", "bronce.ventas"]

for tabla in tablas:
    spark.sql(f"DROP TABLE IF EXISTS {catalogo}.{tabla}")
    print(f"Tabla eliminada: {catalogo}.{tabla}")

if alcance == "todo":
    for carpeta in ["clientes", "productos", "ventas"]:
        dbutils.fs.rm(f"/Volumes/{catalogo}/landing/{volumen}/{carpeta}/", True)
        print(f"Carpeta vaciada: {carpeta}/")

# COMMAND ----------

dbutils.notebook.run("./0.Nb_Configuracion", 600, {"catalogo": catalogo, "volumen": volumen})
print(f"Reinicio terminado con alcance = {alcance}")
