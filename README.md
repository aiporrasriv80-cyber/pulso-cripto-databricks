# Pulso Cripto en Databricks

Proyecto final del programa de Data Engineering de Tecsup.

**Autor:** Antonio Porras  
**Estado:** Pipeline funcional; validación y documentación en curso.

## ¿Qué queremos resolver?

CoinGecko permite consultar precios y datos históricos de criptomonedas,
pero necesitamos organizar esa información para comparar su comportamiento
a lo largo del tiempo.

El proyecto consiste en construir un pipeline en Databricks que descargue
los datos, conserve una copia de las respuestas originales, aplique controles
de calidad y prepare tablas para el análisis.

El caso de uso es el seguimiento de cinco criptomonedas por parte de un
equipo de análisis de riesgo. Es un ejercicio académico con resultados
descriptivos; no busca recomendar inversiones.

## Preguntas del proyecto

1. ¿Qué criptomoneda tuvo mayor volatilidad cada semana?
2. ¿Cómo se relacionan los retornos de Ethereum, Solana y Cardano
   con los de Bitcoin?
3. ¿Cuánto se alejó el precio de USD Coin de su referencia de un dólar?

## Datos y alcance

Trabajaremos con Bitcoin, Ethereum, Solana, Cardano y USD Coin.
La selección será fija para mantener comparaciones entre las mismas monedas.

La carga inicial abarcará los últimos 30 días, con observaciones horarias
y valores expresados en dólares. Después, el proceso correrá una vez al día
y volverá a consultar los últimos tres días para recoger posibles correcciones.

La fuente será la API de CoinGecko, mediante el endpoint:

    /coins/{id}/market_chart

La respuesta contiene precio, capitalización de mercado y volumen
de las últimas 24 horas. Este último es un volumen móvil de 24 horas,
no el volumen negociado exclusivamente durante cada hora.

- [Documentación del endpoint](https://docs.coingecko.com/demo/reference/coins-id-market-chart)
- [Planes de acceso](https://www.coingecko.com/en/api/pricing)

## Cómo se procesarán los datos

El pipeline tendrá tres capas:

| Capa | Contenido |
|---|---|
| Bronze | JSON original y datos de auditoría de la descarga |
| Silver | Observaciones tipadas, depuradas y sin duplicados; registros rechazados en cuarentena |
| Gold | Dimensiones, hechos y agregaciones para responder las preguntas |

Los controles se ejecutarán durante el procesamiento y antes de dar
por válida la salida final. Incluirán revisión de claves, nulos,
duplicados, valores y cobertura temporal.

La carga deberá poder repetirse sin duplicar observaciones.
También se podrá reprocesar la información guardada en Bronze
sin consultar nuevamente la API.

Databricks Workflows coordinará las tareas, su ejecución diaria
y los reintentos ante fallos.

## Herramientas

El procesamiento se realizará en Databricks con Python, PySpark,
SQL y Delta Lake.

VS Code y uv se utilizarán para desarrollar y probar las funciones locales.
GitHub conservará el código, la documentación y el historial de cambios.

El entorno local utiliza Python 3.14. La ejecución en Databricks
usará la versión incluida en su entorno.

## Organización del repositorio

| Carpeta | Uso |
|---|---|
| notebooks/ | Preparación del entorno, ingesta, transformación, modelado y análisis |
| src/cripto/ | Funciones compartidas por los notebooks y las pruebas |
| config/ | Lista de monedas y parámetros sin credenciales |
| jobs/ | Configuración del Workflow de Databricks |
| tests/ | Pruebas automatizadas |
| docs/ | Contexto, arquitectura, diccionario, guía y evidencias |
| Releases/ | Notas de las versiones entregadas |

Los datos del pipeline se almacenarán en Databricks.
El repositorio no incluirá copias completas de las capas.

## Preparación local

Con Git y uv instalados:

    git clone https://github.com/aiporrasriv80-cyber/pulso-cripto-databricks.git
    cd pulso-cripto-databricks
    uv sync
    uv run python --version

Estos pasos preparan el entorno local de desarrollo.
La ejecución del pipeline se hará en Databricks.

## Avance

El pipeline ya se ejecutó de principio a fin en Databricks:
ingesta, transformación, modelado y análisis.

El Job `pulso_criptocoin_dia` completó una ejecución manual
con las cinco tareas en estado `Succeeded`. Está programado
diariamente a las 08:00, hora de Lima.

Se implementaron controles de estructura, valores, duplicados,
cobertura horaria y relaciones del modelo. Las tres preguntas
del proyecto tienen resultados en el notebook de análisis.

Quedan pendientes las pruebas controladas de fallos, los controles
adicionales indicados en la arquitectura y completar las plantillas
de funciones y pruebas locales.

## Documentación

- [Arquitectura y límites actuales](docs/arquitectura.md)
- [Guía de configuración y ejecución](docs/guia_ejecucion.md)
- [Configuración del Job](jobs/cripto_workflow.yml)

## Notebooks

1. [Preparación](notebooks/00_setup.py)
2. [Bronze](notebooks/01_bronze.py)
3. [Silver](notebooks/02_silver.py)
4. [Gold](notebooks/03_gold.py)
5. [Validación y análisis](notebooks/04_validacion_y_analisis.py)

## Fuente

Powered by [CoinGecko](https://www.coingecko.com/en/api).