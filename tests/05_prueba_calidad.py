# Databricks notebook source
# 01. DATOS DE PRUEBA AISLADOS

from datetime import datetime

from pyspark.sql import functions as F

MONEDAS = ["bitcoin", "ethereum", "solana", "cardano", "usd-coin"]

schema = """
    moneda STRING,
    fecha_hora TIMESTAMP,
    fechas_coinciden BOOLEAN,
    precio_usd DOUBLE,
    capitalizacion_usd DOUBLE,
    volumen_24h_usd DOUBLE,
    archivo_origen STRING
"""

fecha = datetime(2026, 12, 1, 12, 0)

datos = [
    ("bitcoin", fecha, True, 100.0, 1000.0, 500.0, "caso_valido"),
    ("bitcoin", fecha, True, -1.0, 1000.0, 500.0, "precio_negativo"),
    ("bitcoin", fecha, True, None, 1000.0, 500.0, "precio_vacio"),
    ("desconocida", fecha, True, 100.0, 1000.0, 500.0, "moneda_invalida"),
    ("bitcoin", None, True, 100.0, 1000.0, 500.0, "fecha_vacia"),
    ("bitcoin", fecha, False, 100.0, 1000.0, 500.0, "fechas_distintas"),
    ("bitcoin", fecha, True, 100.0, -1.0, 500.0, "capitalizacion_negativa"),
    ("bitcoin", fecha, True, 100.0, 1000.0, -1.0, "volumen_negativo"),
]

df_sin_duplicados = spark.createDataFrame(datos, schema)

print(f"Casos preparados: {df_sin_duplicados.count()}")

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

# 03. COMPROBACIÓN AUTOMÁTICA

esperados = {
    "precio_negativo": "Precio inválido",
    "precio_vacio": "Precio inválido",
    "moneda_invalida": "Moneda no válida",
    "fecha_vacia": "Fecha inválida",
    "fechas_distintas": "Las fechas de las series no coinciden",
    "capitalizacion_negativa": "Capitalización inválida",
    "volumen_negativo": "Volumen inválido",
}

obtenidos = {
    fila["archivo_origen"]: fila["motivo_rechazo"]
    for fila in df_cuarentena.select(
        "archivo_origen", "motivo_rechazo"
    ).collect()
}

assert obtenidos == esperados, "Los rechazos no coinciden con lo esperado."
assert df_cuarentena.count() == 7, "Se esperaban siete rechazos."

validos = [
    fila["archivo_origen"]
    for fila in df_validos.select("archivo_origen").collect()
]
assert validos == ["caso_valido"], "El caso válido no se conservó correctamente."

print("Prueba aprobada: 1 caso válido y 7 rechazos con motivos correctos.")