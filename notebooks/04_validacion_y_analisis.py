# Databricks notebook source
# 01. PARÁMETROS Y LECTURA DE GOLD

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "pulso_cripto", "Catálogo")
CATALOG = dbutils.widgets.get("catalog").strip()

if CATALOG != "pulso_cripto":
    raise ValueError("Para este proyecto, selecciona pulso_cripto.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

df_mercado = spark.table(f"{CATALOG}.gold.fact_mercado_horario")
df_monedas = spark.table(f"{CATALOG}.gold.dim_moneda")
df_fechas = spark.table(f"{CATALOG}.gold.dim_fecha")

print("Observaciones:", df_mercado.count())
print("Monedas:", df_monedas.count())
print("Fechas:", df_fechas.count())

# COMMAND ----------

# 02. RETORNOS ENTRE HORAS CONSECUTIVAS

ventana = Window.partitionBy("moneda_id").orderBy("hora_utc")

df_retornos = (
    df_mercado
    .withColumn(
        "precio_anterior",
        F.lag("precio_usd").over(ventana),
    )
    .withColumn(
        "hora_anterior",
        F.lag("hora_utc").over(ventana),
    )
    .withColumn(
        "retorno_pct",
        F.when(
            (
                F.col("hora_utc").cast("long")
                - F.col("hora_anterior").cast("long")
            ) == 3600,
            (
                F.col("precio_usd") / F.col("precio_anterior") - 1
            ) * 100,
        ),
    )
)

display(
    df_retornos
    .groupBy("moneda_id")
    .agg(
        F.count("*").alias("observaciones"),
        F.count("retorno_pct").alias("retornos_calculados"),
    )
    .orderBy("moneda_id")
)

# COMMAND ----------

# 03. VOLATILIDAD SEMANAL

df_volatilidad = (
    df_retornos
    .withColumn(
        "inicio_semana",
        F.to_date(F.date_trunc("week", "hora_utc")),
    )
    .groupBy("moneda_id", "inicio_semana")
    .agg(
        F.count("retorno_pct").alias("retornos"),
        F.stddev_samp("retorno_pct").alias("volatilidad_pct"),
    )
    .filter(F.col("retornos") == 168)
)

ranking_semana = (
    Window
    .partitionBy("inicio_semana")
    .orderBy(F.col("volatilidad_pct").desc())
)

df_ranking_volatilidad = (
    df_volatilidad
    .withColumn("puesto", F.dense_rank().over(ranking_semana))
)

display(
    df_ranking_volatilidad
    .select(
        "inicio_semana",
        "puesto",
        "moneda_id",
        "retornos",
        F.round("volatilidad_pct", 4).alias("volatilidad_pct"),
    )
    .orderBy("inicio_semana", "puesto", "moneda_id")
)

# COMMAND ----------

# 04. CORRELACIÓN DE RETORNOS CON BITCOIN

df_bitcoin = (
    df_retornos
    .filter(F.col("moneda_id") == "bitcoin")
    .select(
        "hora_utc",
        F.col("retorno_pct").alias("retorno_bitcoin"),
    )
)

df_pares = (
    df_retornos
    .filter(F.col("moneda_id").isin("ethereum", "solana", "cardano"))
    .select("moneda_id", "hora_utc", "retorno_pct")
    .join(df_bitcoin, on="hora_utc", how="inner")
    .filter(
        F.col("retorno_pct").isNotNull()
        & F.col("retorno_bitcoin").isNotNull()
    )
)

df_correlacion = (
    df_pares
    .groupBy("moneda_id")
    .agg(
        F.count("*").alias("horas_comparadas"),
        F.corr("retorno_pct", "retorno_bitcoin").alias("correlacion_bitcoin"),
    )
)

display(
    df_correlacion
    .select(
        "moneda_id",
        "horas_comparadas",
        F.round("correlacion_bitcoin", 4).alias("correlacion_bitcoin"),
    )
    .orderBy(F.col("correlacion_bitcoin").desc())
)

# COMMAND ----------

# 05. DESVIACIÓN DE USD COIN RESPECTO A 1 USD

df_usdc = (
    df_mercado
    .filter(F.col("moneda_id") == "usd-coin")
    .withColumn(
        "desviacion_pct",
        (F.col("precio_usd") / F.lit(1.0) - 1) * 100,
    )
    .withColumn(
        "desviacion_absoluta_pct",
        F.abs("desviacion_pct"),
    )
)

df_resumen_usdc = (
    df_usdc
    .agg(
        F.count("*").alias("horas_observadas"),
        F.min("precio_usd").alias("precio_minimo_usd"),
        F.max("precio_usd").alias("precio_maximo_usd"),
        F.avg("desviacion_absoluta_pct").alias("desviacion_media_pct"),
        F.max("desviacion_absoluta_pct").alias("desviacion_maxima_pct"),
        F.sum(
            F.when(F.col("desviacion_absoluta_pct") > 0.1, 1)
            .otherwise(0)
        ).alias("horas_fuera_umbral"),
    )
    .withColumn(
        "porcentaje_fuera_umbral",
        100 * F.col("horas_fuera_umbral") / F.col("horas_observadas"),
    )
)

display(df_resumen_usdc)

display(
    df_usdc
    .select(
        "hora_utc",
        "precio_usd",
        "desviacion_pct",
    )
    .orderBy(F.col("desviacion_absoluta_pct").desc())
    .limit(10)
)

# COMMAND ----------

# 06. VALIDACIÓN DE LOS RESULTADOS

if df_ranking_volatilidad.isEmpty():
    raise ValueError("No hay semanas completas para analizar volatilidad.")

if df_ranking_volatilidad.filter(
    F.col("volatilidad_pct").isNull()
    | F.isnan("volatilidad_pct")
    | (F.col("volatilidad_pct") < 0)
).count() > 0:
    raise ValueError("Se encontraron valores de volatilidad inválidos.")

monedas_correlacion = {
    fila["moneda_id"]
    for fila in df_correlacion.select("moneda_id").collect()
}

if monedas_correlacion != {"ethereum", "solana", "cardano"}:
    raise ValueError("Faltan monedas en el análisis de correlación.")

if df_correlacion.filter(
    (F.col("horas_comparadas") < 2)
    | F.col("correlacion_bitcoin").isNull()
    | F.isnan("correlacion_bitcoin")
    | (F.abs("correlacion_bitcoin") > 1)
).count() > 0:
    raise ValueError("Correlaciones inválidas o con datos insuficientes.")

if df_usdc.isEmpty():
    raise ValueError("No hay observaciones de USD Coin.")

print("Volatilidad: resultados válidos.")
print("Correlación: tres monedas y coeficientes válidos.")
print("USD Coin: observaciones disponibles.")
print("Validación del análisis completada.")