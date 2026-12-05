# Databricks notebook source
# 01. PARÁMETROS DE INGESTA

import re

dbutils.widgets.text("catalog", "pulso_cripto", "Catálogo")
dbutils.widgets.dropdown("dias", "30", ["3", "30"], "Días a consultar")

CATALOG = dbutils.widgets.get("catalog").strip()
DIAS = int(dbutils.widgets.get("dias"))

if not re.fullmatch(r"[a-z][a-z0-9_]*", CATALOG):
    raise ValueError(
        "Catálogo inválido: usa minúsculas, números y guion bajo; "
        "debe comenzar con una letra."
    )

MONEDAS = ["bitcoin", "ethereum", "solana", "cardano", "usd-coin"]
MONEDA_REFERENCIA = "usd"

BASE_URL = "https://api.coingecko.com/api/v3"
RAW_PATH = f"/Volumes/{CATALOG}/bronze/raw_json"

print(f"URL base: {BASE_URL}")
print(f"Destino: {RAW_PATH}")

# COMMAND ----------

# 02. CONEXIÓN HTTP Y REINTENTOS

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

reintentos = Retry(
    total=3,
    backoff_factor=2,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
    respect_retry_after_header=True,
)

session = requests.Session()
session.mount("https://", HTTPAdapter(max_retries=reintentos))
session.headers.update({"Accept": "application/json"})

TIMEOUT = (10, 60)

print("Conexión preparada con hasta 3 reintentos.")

# COMMAND ----------

# Verificar los nombres de los scopes disponibles
scopes = [scope.name for scope in dbutils.secrets.listScopes()]

print("Scope pulso_cripto disponible:", "pulso_cripto" in scopes)

# COMMAND ----------

# 03. AUTENTICACIÓN CON COINGECKO

session.headers.update({
    "x-cg-demo-api-key": dbutils.secrets.get(
        scope="pulso_cripto",
        key="coingecko_api_key",
    )
})

print("Clave recuperada y autenticación configurada.")

# COMMAND ----------

# 04. INGESTA DE LAS CINCO MONEDAS

from datetime import datetime, timezone
from pathlib import Path
import hashlib
import time

FECHA_INGESTA = datetime.now(timezone.utc).strftime("%Y-%m-%d")
campos_esperados = ["prices", "market_caps", "total_volumes"]

for moneda in MONEDAS:
    url = f"{BASE_URL}/coins/{moneda}/market_chart"

    respuesta = session.get(
        url,
        params={
            "vs_currency": MONEDA_REFERENCIA,
            "days": DIAS,
        },
        timeout=TIMEOUT,
    )

    respuesta.raise_for_status()
    datos = respuesta.json()

    if not isinstance(datos, dict):
        raise ValueError(f"{moneda}: respuesta JSON inválida.")

    for campo in campos_esperados:
        if not isinstance(datos.get(campo), list) or not datos[campo]:
            raise ValueError(f"{moneda}: campo inválido o vacío: {campo}")

    carpeta = (
        Path(RAW_PATH)
        / f"fecha_ingesta={FECHA_INGESTA}"
        / moneda
    )
    carpeta.mkdir(parents=True, exist_ok=True)

    contenido = respuesta.content
    huella = hashlib.sha256(contenido).hexdigest()
    archivo = carpeta / f"market_chart_{DIAS}dias_{huella}.json"

    if archivo.exists():
        estado = "ya guardado"
    else:
        with archivo.open("xb") as destino:
            destino.write(contenido)
        estado = "guardado"

    print(f"{moneda}: {len(datos['prices'])} precios | {estado}")

    time.sleep(2)

# COMMAND ----------

# 05. VERIFICACIÓN DE ARCHIVOS EN BRONZE

import json

for moneda in MONEDAS:
    carpeta = (
        Path(RAW_PATH)
        / f"fecha_ingesta={FECHA_INGESTA}"
        / moneda
    )

    archivos = list(carpeta.glob("*.json"))

    if not archivos:
        raise ValueError(f"No hay archivos para {moneda}.")

    for archivo in archivos:
        contenido = json.loads(archivo.read_text(encoding="utf-8"))

        for campo in campos_esperados:
            if not isinstance(contenido.get(campo), list) or not contenido[campo]:
                raise ValueError(
                    f"{moneda}: campo inválido en {archivo.name}: {campo}"
                )

    print(f"{moneda}: {len(archivos)} archivo(s) | JSON verificado")

print("Verificación de Bronze completada.")