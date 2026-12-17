# Databricks notebook source
# MAGIC %md
# MAGIC # 9 · Reiniciar el producto Telemetría
# MAGIC
# MAGIC **Qué hace:** borra el avance para volver a empezar y recrea las tablas vacías con `0.Nb_Configuracion`. Cada tabla se borra junto con su checkpoint; si no, el stream creería que ya leyó los datos. **No se puede deshacer**: solo actúa con `confirmar = SI`.
# MAGIC
# MAGIC | `alcance` | Qué borra | Cómo seguir |
# MAGIC |---|---|---|
# MAGIC | `plata_oro` | Tablas de plata y oro, y el checkpoint de plata | Ejecutar el job |
# MAGIC | `tablas` | Lo anterior, bronce y su checkpoint | Ejecutar el job: vuelve a leer los archivos del volumen |
# MAGIC | `todo` | Lo anterior y los archivos del volumen | Subir los archivos otra vez |
# MAGIC
# MAGIC **Qué lee:** nada.
# MAGIC
# MAGIC **Qué escribe:** elimina y recrea las tablas del catálogo según el alcance.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")
dbutils.widgets.dropdown("alcance", "plata_oro", ["plata_oro", "tablas", "todo"], "Alcance")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
alcance = dbutils.widgets.get("alcance")

# COMMAND ----------

if dbutils.widgets.get("confirmar") != "SI":
    dbutils.notebook.exit("No se borró nada: falta confirmar = SI")

# COMMAND ----------

tablas = ["plata.lecturas", "oro.ultima_lectura_dispositivo", "oro.tendencia_lecturas", "oro.resumen_10_minutos"]
checkpoints = ["plata_lecturas"]
if alcance in ("tablas", "todo"):
    tablas.append("bronce.lecturas")
    checkpoints.append("bronce_lecturas")

for tabla in tablas:
    spark.sql(f"DROP TABLE IF EXISTS {catalogo}.{tabla}")
    print(f"Tabla eliminada: {catalogo}.{tabla}")

for checkpoint in checkpoints:
    dbutils.fs.rm(f"/Volumes/{catalogo}/bronce/checkpoints/{checkpoint}", True)
    print(f"Checkpoint eliminado: {checkpoint}")

if alcance == "todo":
    for archivo in dbutils.fs.ls(f"/Volumes/{catalogo}/landing/{volumen}/"):
        dbutils.fs.rm(archivo.path, True)
        print(f"Archivo eliminado: {archivo.name}")

# COMMAND ----------

dbutils.notebook.run("./0.Nb_Configuracion", 600, {"catalogo": catalogo, "volumen": volumen})
print(f"Reinicio terminado con alcance = {alcance}")
