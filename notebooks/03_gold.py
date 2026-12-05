# Databricks notebook source
# 01. PARÁMETROS Y LECTURA DE SILVER

import re
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "pulso_cripto", "Catálogo")

CATALOG = dbutils.widgets.get("catalog").strip()

if not re.fullmatch(r"[a-z][a-z0-9_]*", CATALOG):
    raise ValueError("Nombre de catálogo inválido.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

df_silver = spark.table(f"{CATALOG}.silver.observaciones")

if df_silver.isEmpty():
    raise ValueError("Silver está vacío. No se puede construir Gold.")

print(f"Origen: {CATALOG}.silver.observaciones")
print(f"Destino: {CATALOG}.gold")
print(f"Observaciones disponibles: {df_silver.count()}")

# COMMAND ----------

# 02. DIMENSIÓN DE MONEDAS

monedas = [
    ("bitcoin", "Bitcoin", "BTC", False),
    ("ethereum", "Ethereum", "ETH", False),
    ("solana", "Solana", "SOL", False),
    ("cardano", "Cardano", "ADA", False),
    ("usd-coin", "USD Coin", "USDC", True),
]

df_dim_moneda = spark.createDataFrame(
    monedas,
    schema="""
        moneda_id STRING,
        nombre STRING,
        simbolo STRING,
        es_estable BOOLEAN
    """,
)

display(df_dim_moneda.orderBy("moneda_id"))

# COMMAND ----------

# 03. DIMENSIÓN DE FECHAS

limites = df_silver.agg(
    F.min(F.to_date("hora_utc")).alias("desde"),
    F.max(F.to_date("hora_utc")).alias("hasta"),
)

df_dim_fecha = (
    limites
    .select(
        F.explode(
            F.sequence("desde", "hasta", F.expr("INTERVAL 1 DAY"))
        ).alias("fecha")
    )
    .withColumn("fecha_id", F.date_format("fecha", "yyyyMMdd").cast("int"))
    .withColumn("anio", F.year("fecha"))
    .withColumn("mes", F.month("fecha"))
    .withColumn("dia", F.dayofmonth("fecha"))
    .withColumn("anio_mes", F.date_format("fecha", "yyyy-MM"))
    .withColumn(
        "inicio_semana",
        F.to_date(F.date_trunc("week", "fecha")),
    )
    .select(
        "fecha_id",
        "fecha",
        "anio",
        "mes",
        "dia",
        "anio_mes",
        "inicio_semana",
    )
)

display(df_dim_fecha.orderBy("fecha"))

# COMMAND ----------

# 04. TABLA DE HECHOS HORARIA

df_fact_mercado = (
    df_silver
    .select(
        F.col("moneda").alias("moneda_id"),
        F.date_format("hora_utc", "yyyyMMdd").cast("int").alias("fecha_id"),
        "hora_utc",
        F.hour("hora_utc").alias("hora"),
        F.col("fecha_hora").alias("instante_observado"),
        "precio_usd",
        "capitalizacion_usd",
        "volumen_24h_usd",
    )
)

display(
    df_fact_mercado
    .orderBy("moneda_id", "hora_utc")
    .limit(10)
)

print(f"Filas del hecho: {df_fact_mercado.count()}")

# COMMAND ----------

display(
    df_fact_mercado
    .groupBy("moneda_id")
    .count()
    .orderBy("moneda_id")
)

# COMMAND ----------

# 05. VALIDACIÓN DEL MODELO GOLD

def validar_clave(df, columnas, nombre):
    condicion_nulos = F.col(columnas[0]).isNull()

    for columna in columnas[1:]:
        condicion_nulos = condicion_nulos | F.col(columna).isNull()

    if df.filter(condicion_nulos).count() > 0:
        raise ValueError(f"{nombre}: hay claves nulas.")

    duplicados = (
        df.groupBy(*columnas)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicados > 0:
        raise ValueError(f"{nombre}: hay claves duplicadas.")

    print(f"{nombre}: claves completas y únicas.")


validar_clave(df_dim_moneda, ["moneda_id"], "dim_moneda")
validar_clave(df_dim_fecha, ["fecha_id"], "dim_fecha")
validar_clave(
    df_fact_mercado,
    ["moneda_id", "hora_utc"],
    "fact_mercado_horario",
)

monedas_sin_dimension = df_fact_mercado.join(
    df_dim_moneda,
    on="moneda_id",
    how="left_anti",
).count()

fechas_sin_dimension = df_fact_mercado.join(
    df_dim_fecha,
    on="fecha_id",
    how="left_anti",
).count()

if monedas_sin_dimension > 0:
    raise ValueError("Hay monedas del hecho sin correspondencia en dim_moneda.")

if fechas_sin_dimension > 0:
    raise ValueError("Hay fechas del hecho sin correspondencia en dim_fecha.")

if df_fact_mercado.count() != df_silver.count():
    raise ValueError("El número de filas del hecho no coincide con Silver.")

print("Relaciones con dimensiones: correctas.")
print("Cantidad de filas respecto a Silver: correcta.")
print("Validación de Gold completada.")

# COMMAND ----------

# 06. GUARDADO DE TABLAS GOLD

tablas_gold = {
    "dim_moneda": df_dim_moneda,
    "dim_fecha": df_dim_fecha,
    "fact_mercado_horario": df_fact_mercado,
}

for nombre, dataframe in tablas_gold.items():
    tabla = f"{CATALOG}.gold.{nombre}"

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(tabla)
    )

    print(f"Guardada: {tabla} | Filas: {spark.table(tabla).count()}")

display(spark.sql(f"SHOW TABLES IN `{CATALOG}`.`gold`"))