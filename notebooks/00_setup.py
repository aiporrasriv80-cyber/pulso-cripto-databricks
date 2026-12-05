# Databricks notebook source
# 01. PARÁMETROS DEL PROYECTO

import re

dbutils.widgets.text("catalog", "pulso_cripto", "Catálogo")

CATALOG = dbutils.widgets.get("catalog").strip()

if not re.fullmatch(r"[a-z][a-z0-9_]*", CATALOG):
    raise ValueError(
        "Catálogo inválido: usa minúsculas, números y guion bajo; "
        "debe comenzar con una letra."
    )

SCHEMAS = ("bronze", "silver", "gold")
RAW_VOLUME = "raw_json"

print(f"Catálogo: {CATALOG}")
print(f"Esquemas: {', '.join(SCHEMAS)}")
print(f"Volumen de origen: {CATALOG}.bronze.{RAW_VOLUME}")

# COMMAND ----------

# 02. CREACIÓN DEL CATÁLOGO Y ESQUEMAS

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")

for schema in SCHEMAS:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{schema}`"
    )
    print(f"Disponible: {CATALOG}.{schema}")

spark.sql(f"USE CATALOG `{CATALOG}`")

display(spark.sql(f"SHOW SCHEMAS IN `{CATALOG}`"))

# COMMAND ----------

# 03. VOLUMEN PARA LOS JSON ORIGINALES

spark.sql(
    f"""
    CREATE VOLUME IF NOT EXISTS
    `{CATALOG}`.`bronze`.`{RAW_VOLUME}`
    """
)

RAW_PATH = f"/Volumes/{CATALOG}/bronze/{RAW_VOLUME}"

print(f"Ruta de archivos originales: {RAW_PATH}")

display(spark.sql(f"SHOW VOLUMES IN `{CATALOG}`.`bronze`"))

# COMMAND ----------

# 04. VERIFICACIÓN DEL VOLUMEN

archivos = dbutils.fs.ls(RAW_PATH)

print(f"Catálogo: {CATALOG}")
print(f"Ruta accesible: {RAW_PATH}")
print(f"Elementos encontrados: {len(archivos)}")
print("Setup completado.")