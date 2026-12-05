# Databricks notebook source
# 01. PARÁMETROS DE SILVER

import re

dbutils.widgets.text("catalog", "pulso_cripto", "Catálogo")

CATALOG = dbutils.widgets.get("catalog").strip()

if not re.fullmatch(r"[a-z][a-z0-9_]*", CATALOG):
    raise ValueError(
        "Catálogo inválido: usa minúsculas, números y guion bajo; "
        "debe comenzar con una letra."
    )

RAW_PATH = f"/Volumes/{CATALOG}/bronze/raw_json"

MONEDAS = ["bitcoin", "ethereum", "solana", "cardano", "usd-coin"]

spark.conf.set("spark.sql.session.timeZone", "UTC")

print(f"Origen: {RAW_PATH}")
print(f"Destino: {CATALOG}.silver")
print("Zona horaria: UTC")

# COMMAND ----------

# 02. LECTURA DE LOS JSON DE BRONZE

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    ArrayType,
    DoubleType,
)
from pyspark.sql.types import StringType

serie = ArrayType(ArrayType(DoubleType()))

schema = StructType([
    StructField("prices", serie, True),
    StructField("market_caps", serie, True),
    StructField("total_volumes", serie, True),
    StructField("_corrupt_record", StringType(), True),
])

df_raw = (
    spark.read
    .schema(schema)
    .option("multiLine", True)
    .option("recursiveFileLookup", True)
    .option("pathGlobFilter", "*.json")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .json(RAW_PATH)
    .select(
        "*",
        F.col("_metadata.file_path").alias("archivo_origen"),
        F.col("_metadata.file_modification_time").alias("fecha_archivo"),
    )
    .withColumn(
        "moneda",
        F.regexp_extract("archivo_origen", r"/([^/]+)/[^/]+\.json$", 1),
    )
)

display(
    df_raw.select(
        "moneda",
        F.size("prices").alias("cantidad_precios"),
        F.size("market_caps").alias("cantidad_capitalizaciones"),
        F.size("total_volumes").alias("cantidad_volumenes"),
    )
)

# COMMAND ----------

# 03. APLANAMIENTO Y COINCIDENCIA DE FECHAS

df_aplanado = (
    df_raw
    .withColumn(
        "observacion",
        F.explode(
            F.arrays_zip("prices", "market_caps", "total_volumes")
        ),
    )
    .select(
        "moneda",
        "archivo_origen",
        "fecha_archivo",
        F.get("observacion.prices", 0).alias("timestamp_precio"),
        F.get("observacion.prices", 1).alias("precio_usd"),
        F.get("observacion.market_caps", 0).alias("timestamp_capitalizacion"),
        F.get("observacion.market_caps", 1).alias("capitalizacion_usd"),
        F.get("observacion.total_volumes", 0).alias("timestamp_volumen"),
        F.get("observacion.total_volumes", 1).alias("volumen_24h_usd"),
    )
    .withColumn(
        "fechas_coinciden",
        F.coalesce(
            (F.col("timestamp_precio") == F.col("timestamp_capitalizacion"))
            & (F.col("timestamp_precio") == F.col("timestamp_volumen")),
            F.lit(False),
        ),
    )
)

display(
    df_aplanado.groupBy("moneda", "fechas_coinciden")
    .count()
    .orderBy("moneda", "fechas_coinciden")
)

# COMMAND ----------

# 04. FECHAS Y DEDUPLICACIÓN

from pyspark.sql.window import Window

df_tipado = df_aplanado.withColumn(
    "fecha_hora",
    F.expr("timestamp_millis(try_cast(timestamp_precio AS BIGINT))"),
)

ventana = (
    Window
    .partitionBy("moneda", "fecha_hora")
    .orderBy(
        F.col("fecha_archivo").desc(),
        F.col("archivo_origen").desc(),
    )
)

df_sin_duplicados = (
    df_tipado
    .withColumn("orden", F.row_number().over(ventana))
    .filter(F.col("orden") == 1)
    .drop("orden")
)

display(
    df_sin_duplicados
    .groupBy("moneda")
    .count()
    .orderBy("moneda")
)

# COMMAND ----------

# 05. VALIDACIÓN Y CUARENTENA

df_validado = df_sin_duplicados.withColumn(
    "motivo_rechazo",
    F.concat_ws(
        "; ",
        F.when(
            F.col("moneda").isNull() | ~F.col("moneda").isin(MONEDAS),
            "Moneda no válida",
        ),
        F.when(
            F.col("fecha_hora").isNull(),
            "Fecha inválida",
        ),
        F.when(
            ~F.col("fechas_coinciden"),
            "Las fechas de las series no coinciden",
        ),
        F.when(
            F.col("precio_usd").isNull()
            | F.isnan("precio_usd")
            | (F.col("precio_usd") <= 0),
            "Precio inválido",
        ),
        F.when(
            F.col("capitalizacion_usd").isNull()
            | F.isnan("capitalizacion_usd")
            | (F.col("capitalizacion_usd") < 0),
            "Capitalización inválida",
        ),
        F.when(
            F.col("volumen_24h_usd").isNull()
            | F.isnan("volumen_24h_usd")
            | (F.col("volumen_24h_usd") < 0),
            "Volumen inválido",
        ),
    ),
)

df_validos = df_validado.filter(
    F.col("motivo_rechazo") == ""
).drop("motivo_rechazo")

df_cuarentena = df_validado.filter(
    F.col("motivo_rechazo") != ""
)

print(f"Registros válidos: {df_validos.count()}")
print(f"Registros en cuarentena: {df_cuarentena.count()}")

display(
    df_cuarentena.select(
        "moneda",
        "fecha_hora",
        "motivo_rechazo",
        "archivo_origen",
    )
)

# COMMAND ----------

# 06. GUARDADO DE TABLAS SILVER

TABLA_OBSERVACIONES = f"{CATALOG}.silver.observaciones"
TABLA_CUARENTENA = f"{CATALOG}.silver.cuarentena"

if df_validos.isEmpty():
    raise ValueError("No hay registros válidos. Se detiene el guardado.")

df_validos.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(TABLA_OBSERVACIONES)

df_cuarentena.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(TABLA_CUARENTENA)

print(f"Tabla guardada: {TABLA_OBSERVACIONES}")
print(f"Tabla guardada: {TABLA_CUARENTENA}")

display(spark.sql(f"SHOW TABLES IN `{CATALOG}`.`silver`"))

# COMMAND ----------

# 07. VERIFICACIÓN DE LA TABLA GUARDADA

df_guardado = spark.table(TABLA_OBSERVACIONES)

total = df_guardado.count()

duplicados = (
    df_guardado
    .groupBy("moneda", "fecha_hora")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

monedas_guardadas = {
    fila["moneda"]
    for fila in df_guardado.select("moneda").distinct().collect()
}

if total == 0:
    raise ValueError("La tabla de observaciones está vacía.")

if duplicados > 0:
    raise ValueError("Existen claves duplicadas en Silver.")

if monedas_guardadas != set(MONEDAS):
    raise ValueError("Las monedas guardadas no coinciden con las esperadas.")

print(f"Registros guardados: {total}")
print(f"Claves duplicadas: {duplicados}")
print(f"Monedas presentes: {len(monedas_guardadas)}")
print("Verificación de Silver completada.")

display(
    df_guardado
    .groupBy("moneda")
    .agg(
        F.count("*").alias("observaciones"),
        F.min("fecha_hora").alias("desde"),
        F.max("fecha_hora").alias("hasta"),
    )
    .orderBy("moneda")
)

# COMMAND ----------

# 08. ALINEACIÓN POR HORA UTC

ventana_hora = (
    Window
    .partitionBy("moneda", "hora_utc")
    .orderBy(
        F.col("fecha_hora").desc(),
        F.col("fecha_archivo").desc(),
        F.col("archivo_origen").desc(),
    )
)

df_horario = (
    df_guardado
    .withColumn("hora_utc", F.date_trunc("hour", "fecha_hora"))
    .withColumn("orden_hora", F.row_number().over(ventana_hora))
    .filter(F.col("orden_hora") == 1)
    .drop("orden_hora")
)

display(
    df_horario
    .groupBy("moneda")
    .agg(
        F.count("*").alias("horas"),
        F.min("hora_utc").alias("desde"),
        F.max("hora_utc").alias("hasta"),
    )
    .orderBy("moneda")
)

# COMMAND ----------

# 09. CONTROL DE COBERTURA HORARIA

df_cobertura = (
    df_horario
    .groupBy("moneda")
    .agg(
        F.countDistinct("hora_utc").alias("horas_disponibles"),
        F.min("hora_utc").alias("desde"),
        F.max("hora_utc").alias("hasta"),
    )
    .withColumn(
        "horas_esperadas",
        (
            (F.col("hasta").cast("long") - F.col("desde").cast("long"))
            / 3600
            + 1
        ).cast("long"),
    )
    .withColumn(
        "horas_faltantes",
        F.col("horas_esperadas") - F.col("horas_disponibles"),
    )
    .withColumn(
        "cobertura_pct",
        F.round(
            100 * F.col("horas_disponibles") / F.col("horas_esperadas"),
            2,
        ),
    )
)

display(df_cobertura.orderBy("moneda"))

if df_cobertura.filter(F.col("horas_faltantes") > 0).count() > 0:
    raise ValueError(
        "Se detectaron horas faltantes. Revisar antes de continuar."
    )

print("Control aprobado: sin huecos horarios dentro de cada período.")

# COMMAND ----------

# 10. GUARDADO FINAL DE SILVER

TABLA_OBSERVACIONES = f"{CATALOG}.silver.observaciones"
TABLA_CUARENTENA = f"{CATALOG}.silver.cuarentena"

if df_horario.isEmpty():
    raise ValueError("No hay observaciones válidas para guardar.")

(
    df_horario.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TABLA_OBSERVACIONES)
)

(
    df_cuarentena.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(TABLA_CUARENTENA)
)

print(f"Observaciones guardadas: {spark.table(TABLA_OBSERVACIONES).count()}")
print(f"Registros en cuarentena: {spark.table(TABLA_CUARENTENA).count()}")