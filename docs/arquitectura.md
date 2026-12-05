# Arquitectura del proyecto

El procesamiento se realiza en Databricks con notebooks Python,
PySpark y tablas Delta. GitHub conserva el código y la documentación.

## Flujo de datos

```mermaid
flowchart TD
    API["CoinGecko API"] --> B["Bronze: JSON originales"]
    B --> S["Silver: transformación y validación"]
    S --> Q["Tabla de cuarentena"]
    S --> G["Gold: modelo dimensional"]
    G --> A["Análisis de las tres preguntas"]
```

## Capas

| Capa | Almacenamiento | Contenido |
|---|---|---|
| Bronze | Volumen `pulso_cripto.bronze.raw_json` | Respuestas originales de CoinGecko |
| Silver | Tablas Delta | Observaciones horarias válidas y registros rechazados |
| Gold | Tablas Delta | Dos dimensiones y un hecho horario |

### Bronze

Los archivos se organizan por fecha de ingesta UTC y moneda:

    fecha_ingesta=AAAA-MM-DD/<moneda>/market_chart_<dias>dias_<hash>.json

El hash identifica el contenido de la respuesta.
Dentro de la misma fecha y moneda, guardar nuevamente una respuesta
idéntica no crea otro archivo.

Una respuesta distinta se conserva como una nueva versión.
La deduplicación de las observaciones se realiza en Silver.

### Silver

El notebook lee los JSON de todas las fechas disponibles y:

1. Interpreta las tres series con un esquema explícito.
2. Aplana los arreglos.
3. Comprueba la coincidencia de sus marcas de tiempo.
4. Convierte el timestamp a fecha y hora UTC.
5. Deduplica por moneda e instante, priorizando el archivo más reciente.
6. Separa los registros que incumplen las reglas de calidad.
7. Conserva la última observación de cada moneda dentro de cada hora.
8. Comprueba los huecos internos del período disponible.
9. Guarda las tablas mediante reconstrucción completa.

La fecha de modificación del archivo se utiliza para priorizar versiones.
No contamos todavía con una marca de extracción persistida por lote.

Tablas:

- `silver.observaciones`
- `silver.cuarentena`

La cuarentena conserva el motivo del rechazo y el archivo de origen
de las observaciones rechazadas por las reglas implementadas.

### Gold

| Tabla | Grano | Clave |
|---|---|---|
| `dim_moneda` | Una criptomoneda | `moneda_id` |
| `dim_fecha` | Un día calendario | `fecha_id` |
| `fact_mercado_horario` | Una moneda en una hora UTC | `moneda_id` + `hora_utc` |

El calendario se genera entre la fecha mínima y máxima de Silver.

```mermaid
flowchart TD
    M["dim_moneda"] -->|"1 a muchos: moneda_id"| F["fact_mercado_horario"]
    D["dim_fecha"] -->|"1 a muchos: fecha_id"| F
```

Las relaciones se validan mediante controles de unicidad,
nulidad y correspondencia de claves. El código no declara
restricciones físicas de clave primaria o foránea en Databricks.

Para consumir el modelo en Power BI, las relaciones deben configurarse
en el modelo semántico.

## Orquestación

El Job `pulso_criptocoin_dia` ejecuta las tareas en este orden:

| Orden | Tarea | Notebook |
|---|---|---|
| 1 | setup | 00_setup |
| 2 | broze | 01_bronze |
| 3 | silver | 02_silver |
| 4 | gold | 03_gold |
| 5 | validacion_analisis | 04_validacion_y_analisis |

Cada tarea depende del éxito de la anterior.

- Cómputo: Serverless CPU.
- Entorno probado: Environment 6.
- Programación: diaria a las 08:00, America/Lima.
- Actualización: últimos tres días.
- Carga inicial: últimos 30 días.
- Credencial: secret scope `pulso_cripto`, clave `coingecko_api_key`.

La configuración exportada está en `jobs/cripto_workflow.yml`.

## Reproceso

Bronze conserva los archivos originales.
Silver y Gold se reconstruyen con `overwrite`.

Para reprocesar sin descargar datos, se ejecutan los notebooks
desde Silver en adelante. No es necesario consultar CoinGecko.

## Criterios del análisis

- Todas las fechas y horas se trabajan en UTC.
- Volatilidad: desviación estándar de retornos horarios porcentuales.
- Ranking semanal: solo semanas con 168 retornos disponibles.
- Correlación: retornos de horas coincidentes con Bitcoin.
- Los retornos se calculan únicamente entre horas consecutivas.
- USD Coin: desviación respecto a 1 USD.
- Umbral descriptivo de desviación: 0,1 %.

Las respuestas se muestran en el notebook de análisis.
No se crean tablas adicionales para estos resultados.

## Límites actuales

- Alinear por hora no hace que las observaciones originales
  correspondan al mismo segundo.
- La cobertura verifica huecos entre el mínimo y máximo de cada moneda;
  no garantiza por sí sola un período común ni datos recientes.
- No se ha implementado un control de frescura.
- El manejo de archivos corruptos completos requiere una comprobación
  adicional antes del aplanamiento.
- El parámetro de ingesta es relativo; no admite fechas arbitrarias.
- La escritura de varias tablas no es una única transacción conjunta.
- El volumen de 24 horas y la capitalización no deben sumarse
  entre observaciones horarias.

## Desarrollo local

VS Code y uv se utilizan para trabajar con los archivos del repositorio.
El entorno local usa Python 3.14.

Los notebooks se ejecutan con el Python del entorno de Databricks.
Los archivos de `src/` y `tests/` siguen siendo plantillas pendientes
de implementación.
