# Guía de ejecución

El pipeline se ejecuta en Databricks. El entorno local con uv sirve
para trabajar con el código y la documentación.

## Requisitos

- Un workspace de Databricks con Unity Catalog y cómputo Serverless.
- Permisos para crear el catálogo, esquemas, volumen y tablas.
- Una cuenta de CoinGecko con clave del plan Demo.

## 1. Importar los notebooks

Importar los archivos de `notebooks/` al workspace como notebooks Python,
conservando este orden:

1. `00_setup.py`
2. `01_bronze.py`
3. `02_silver.py`
4. `03_gold.py`
5. `04_validacion_y_analisis.py`

Seleccionar Serverless CPU. El proyecto se probó con Environment 6.

## 2. Preparar el almacenamiento

Ejecutar todas las celdas de `00_setup` con:

- `catalog`: `pulso_cripto`

El notebook crea los esquemas `bronze`, `silver` y `gold`, y el volumen:

    /Volumes/pulso_cripto/bronze/raw_json

La creación usa `IF NOT EXISTS`: repetir el setup no elimina datos.

## 3. Configurar la clave de CoinGecko

Esta configuración se realiza una sola vez por workspace.

Crear un secret scope llamado `pulso_cripto`. Para abrir el formulario,
añadir `#secrets/createScope` al dominio del workspace.

Guardar dentro una clave con el nombre `coingecko_api_key`.
Puede hacerse desde un notebook temporal:

    from getpass import getpass
    from databricks.sdk import WorkspaceClient

    cliente = WorkspaceClient()
    clave = getpass("API key Demo de CoinGecko: ").strip()

    try:
        if not clave:
            raise ValueError("La clave está vacía.")

        cliente.secrets.put_secret(
            scope="pulso_cripto",
            key="coingecko_api_key",
            string_value=clave,
        )
        print("Clave guardada.")
    finally:
        del clave

Introducir la clave en el campo interactivo y presionar Enter.
No escribirla como texto dentro del código.

Retirar el notebook temporal cuando termine la configuración.
`01_bronze` recupera la credencial mediante `dbutils.secrets.get()`.

El usuario que ejecute el Job debe tener acceso al secreto y a los datos.

## 4. Ejecutar la carga inicial

Ejecutar los notebooks en orden.

En `01_bronze`, usar:

- `catalog`: `pulso_cripto`
- `dias`: `30`
- `fecha_inicio`: vacío.
- `fecha_fin`: vacío.

Esto descarga el histórico de las cinco monedas y conserva los JSON
originales en el volumen.

Los notebooks siguientes procesan todo el histórico disponible en Bronze.

## 5. Comprobar los resultados

Silver contiene:

- `pulso_cripto.silver.observaciones`
- `pulso_cripto.silver.cuarentena`

Gold contiene:

- `pulso_cripto.gold.dim_moneda`
- `pulso_cripto.gold.dim_fecha`
- `pulso_cripto.gold.fact_mercado_horario`

El hecho tiene una fila por moneda y hora UTC.
Los conteos cambian conforme se incorporan nuevas observaciones.

`04_validacion_y_analisis` calcula volatilidad semanal,
correlación de retornos con Bitcoin y desviación de USD Coin
respecto a un dólar. Los resultados se muestran en el notebook;
no se guardan como tablas adicionales.

## 6. Configurar el Job

La configuración exportada está en `jobs/cripto_workflow.yml`.

Las rutas `/Workspace/Users/...` corresponden al workspace del autor.
Antes de reutilizar el YAML, reemplazarlas por las rutas donde se
importaron los notebooks. Conservar la estructura YAML y la indentación.

También puede recrearse el Job desde la interfaz con estas tareas:

| Tarea | Notebook | Depende de |
|---|---|---|
| setup | 00_setup | — |
| broze | 01_bronze | setup |
| silver | 02_silver | broze |
| gold | 03_gold | silver |
| validacion_analisis | 04_validacion_y_analisis | gold |

`broze` es el nombre de la tarea en la configuración exportada.
El notebook y el esquema mantienen el nombre `bronze`.

En todas las tareas, configurar `catalog = pulso_cripto`.
En la tarea `broze`, configurar además `dias = 3`.

Mantener `fecha_inicio` y `fecha_fin` vacíos en la tarea `broze`.

Usar Serverless y el entorno del notebook. Ejecutar las tareas
dependientes solo cuando la anterior termine correctamente.
Revisar la configuración de reintentos exportada.

Si se crea el Job antes de cargar el histórico inicial, ejecutar
primero Bronze con `dias = 30`; la actualización de tres días
no sustituye esa carga inicial.

## 7. Probar y programar

Ejecutar primero el Job manualmente con `Run now`.
Comprobar que las cinco tareas terminen en `Succeeded`.

El Job del proyecto se llama `pulso_criptocoin_dia` y está programado
diariamente a las 08:00, zona `America/Lima`.

En otro workspace, mantener la programación pausada hasta completar
la configuración y la prueba manual.

La ejecución programada depende de la disponibilidad de la API
y de las cuotas de Databricks Free Edition.

## 8. Reprocesar sin consultar la API

Para reconstruir las tablas con los archivos existentes, ejecutar:

    02_silver → 03_gold → 04_validacion_y_analisis

No ejecutar `01_bronze` en este caso.

Silver y Gold usan `overwrite`: reconstruyen sus tablas.
Por eso es necesario conservar los archivos originales de Bronze.

## 9. Ejecutar un backfill por fechas

El backfill permite consultar nuevamente un período histórico.

En el Job, seleccionar “Run now with different settings”,
mantener seleccionadas las cinco tareas y configurar:

- `catalog`: `pulso_cripto`
- `fecha_inicio`: fecha inicial en formato YYYY-MM-DD.
- `fecha_fin`: fecha final en formato YYYY-MM-DD.

Ambas fechas deben completarse. El período incluye ambos días,
se interpreta en UTC y debe abarcar entre 2 y 90 días completos.
La fecha final debe ser anterior al día actual en UTC y la inicial
debe estar dentro de los últimos 365 días.

Cuando ambas fechas están completas, se ignora `dias`.
Cuando ambas están vacías, se utiliza `dias`.

Bronze conserva los JSON descargados. Silver procesa todos los
archivos acumulados y deduplica las observaciones. Gold reconstruye
sus tablas con el histórico disponible.

Los valores indicados en “Run now with different settings” se aplican
únicamente a esa ejecución. Mantener ambas fechas vacías en la
configuración habitual del Job para la actualización diaria.

### Prueba realizada

- Período: 2026-12-01 a 2026-12-02.
- Run ID: 594781381619547.
- Resultado: las cinco tareas finalizaron en Succeeded.
- Silver: 3610 observaciones y 0 registros en cuarentena.
- Gold: 5 monedas, 31 fechas y 3610 observaciones.

Estos conteos corresponden al histórico acumulado tras la prueba,
no únicamente al período solicitado.

## 10. Prueba de calidad

Importar tests/05_prueba_calidad.py como notebook en Databricks
y ejecutar todas sus celdas con Serverless.

La prueba utiliza datos sintéticos en memoria y una copia de las
reglas de validación de Silver. No consulta la API ni escribe tablas.

Comprueba un caso válido y siete casos inválidos, verificando
automáticamente los motivos de rechazo.

Resultado obtenido: 1 caso válido y 7 rechazos correctos.
El notebook se ejecuta manualmente y no forma parte del Job.

## Fuente

Powered by [CoinGecko](https://www.coingecko.com/en/api).
