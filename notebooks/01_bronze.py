# Databricks notebook source
# 01. PARÁMETROS DE INGESTA

import re

dbutils.widgets.text("catalog", "pulso_cripto", "Catálogo")
dbutils.widgets.dropdown("dias", "30", ["3", "30"], "Días a consultar")
dbutils.widgets.text("fecha_inicio", "", "Fecha inicio: YYYY-MM-DD")
dbutils.widgets.text("fecha_fin", "", "Fecha fin: YYYY-MM-DD")

CATALOG = dbutils.widgets.get("catalog").strip()
DIAS = int(dbutils.widgets.get("dias"))
FECHA_INICIO = dbutils.widgets.get("fecha_inicio").strip()
FECHA_FIN = dbutils.widgets.get("fecha_fin").strip()

if bool(FECHA_INICIO) != bool(FECHA_FIN):
    raise ValueError("Debes completar ambas fechas o dejar ambas vacías.")

MODO_BACKFILL = bool(FECHA_INICIO)

print("Modo:", "backfill por fechas" if MODO_BACKFILL else "consulta por días")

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

# 02. VALIDACIÓN DEL PERÍODO HISTÓRICO

from datetime import date, datetime, time as hora, timedelta, timezone

if MODO_BACKFILL:
    try:
        inicio = date.fromisoformat(FECHA_INICIO)
        fin = date.fromisoformat(FECHA_FIN)
    except ValueError:
        raise ValueError("Las fechas deben tener formato YYYY-MM-DD.")

    hoy_utc = datetime.now(timezone.utc).date()
    cantidad_dias = (fin - inicio).days + 1

    if not 2 <= cantidad_dias <= 90:
        raise ValueError("El backfill debe abarcar entre 2 y 90 días.")

    if fin >= hoy_utc:
        raise ValueError("La fecha final debe ser anterior a hoy en UTC.")

    if inicio <= hoy_utc - timedelta(days=365):
        raise ValueError("El inicio debe estar dentro de los últimos 365 días.")

    DESDE_UNIX = int(
        datetime.combine(inicio, hora.min, tzinfo=timezone.utc).timestamp()
    )
    HASTA_UNIX = int(
        datetime.combine(
            fin + timedelta(days=1), hora.min, tzinfo=timezone.utc
        ).timestamp()
    )

    print(f"Backfill: {inicio} a {fin}, ambos incluidos.")
    print(f"Días solicitados: {cantidad_dias}")
else:
    print(f"Consulta habitual: últimos {DIAS} días.")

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

if MODO_BACKFILL:
    endpoint = "market_chart/range"
    parametros = {
        "vs_currency": MONEDA_REFERENCIA,
        "from": DESDE_UNIX,
        "to": HASTA_UNIX,
    }
    etiqueta = f"{FECHA_INICIO}_{FECHA_FIN}"
else:
    endpoint = "market_chart"
    parametros = {
        "vs_currency": MONEDA_REFERENCIA,
        "days": DIAS,
    }
    etiqueta = f"{DIAS}dias"

for moneda in MONEDAS:
    url = f"{BASE_URL}/coins/{moneda}/{endpoint}"

    respuesta = session.get(
        url,
        params=parametros,
        timeout=TIMEOUT,
    )
    respuesta.raise_for_status()
    datos = respuesta.json()

    if not isinstance(datos, dict):
        raise ValueError(f"{moneda}: respuesta JSON inválida.")

    for campo in campos_esperados:
        if not isinstance(datos.get(campo), list) or not datos[campo]:
            raise ValueError(f"{moneda}: campo {campo} vacío o inválido.")

    carpeta = Path(RAW_PATH) / f"fecha_ingesta={FECHA_INGESTA}" / moneda
    carpeta.mkdir(parents=True, exist_ok=True)

    contenido = respuesta.content
    huella = hashlib.sha256(contenido).hexdigest()
    archivo = carpeta / f"market_chart_{etiqueta}_{huella}.json"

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