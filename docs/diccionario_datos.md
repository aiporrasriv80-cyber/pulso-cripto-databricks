# Diccionario de datos

Catálogo: `pulso_cripto`  
Esquema: `gold`  
Formato: Delta  
Zona horaria: UTC

## dim_moneda

Una fila por criptomoneda. Clave: `moneda_id`.

| Campo | Tipo | Descripción |
|---|---|---|
| moneda_id | STRING | Identificador de CoinGecko; por ejemplo, bitcoin |
| nombre | STRING | Nombre de la moneda |
| simbolo | STRING | Símbolo utilizado para presentación |
| es_estable | BOOLEAN | Indica si es una moneda diseñada para mantener una referencia estable |

El catálogo contiene Bitcoin, Ethereum, Solana, Cardano y USD Coin.

`es_estable = true` identifica USD Coin. Es una clasificación,
no una garantía de que su precio sea exactamente 1 USD.

## dim_fecha

Una fila por día calendario entre las fechas mínima y máxima
de Silver. Clave: `fecha_id`.

| Campo | Tipo | Descripción |
|---|---|---|
| fecha_id | INT | Fecha en formato numérico AAAAMMDD |
| fecha | DATE | Día calendario |
| anio | INT | Año |
| mes | INT | Mes, de 1 a 12 |
| dia | INT | Día del mes |
| anio_mes | STRING | Período con formato AAAA-MM |
| inicio_semana | DATE | Lunes de la semana correspondiente |

La dimensión incluye fechas continuas. Que un día exista en ella
no significa que tenga 24 horas de observaciones disponibles.

## fact_mercado_horario

Una fila por moneda y hora UTC.

Clave compuesta: `moneda_id` + `hora_utc`.

| Campo | Tipo | Descripción |
|---|---|---|
| moneda_id | STRING | Identificador relacionado con dim_moneda |
| fecha_id | INT | Fecha UTC relacionada con dim_fecha |
| hora_utc | TIMESTAMP | Inicio de la hora utilizada para agrupar la observación |
| hora | INT | Hora UTC, de 0 a 23 |
| instante_observado | TIMESTAMP | Marca de tiempo original de la observación |
| precio_usd | DOUBLE | Precio de la moneda expresado en USD |
| capitalizacion_usd | DOUBLE | Capitalización de mercado observada, expresada en USD |
| volumen_24h_usd | DOUBLE | Volumen móvil de las últimas 24 horas, expresado en USD |

Cuando existen varias observaciones de una moneda en una hora,
se conserva la de mayor `instante_observado`.

`hora_utc` permite alinear las series por hora, pero no significa
que todas las monedas fueran observadas exactamente al mismo instante.

### Uso de los valores

- Precio: puede analizarse como promedio, mínimo, máximo o último valor,
  según la pregunta.
- Capitalización: no sumar entre horas.
- Volumen de 24 horas: no sumar entre horas, porque sus ventanas se solapan.
- Retorno porcentual: no sumar para obtener un rendimiento acumulado;
  este requiere composición de retornos.

## Relaciones del modelo

| Dimensión | Hecho | Cardinalidad prevista |
|---|---|---|
| dim_moneda.moneda_id | fact_mercado_horario.moneda_id | 1 a muchos |
| dim_fecha.fecha_id | fact_mercado_horario.fecha_id | 1 a muchos |

El pipeline comprueba claves completas, unicidad y correspondencia.
Las relaciones deben configurarse en Power BI si se utiliza
para consumir el modelo.

## Cálculos del notebook de análisis

Estos campos se calculan durante el análisis y no están guardados
en las tres tablas Gold.

| Campo | Definición |
|---|---|
| retorno_pct | `(precio_actual / precio_anterior - 1) × 100`, solo entre horas consecutivas |
| volatilidad_pct | Desviación estándar muestral de los retornos horarios porcentuales |
| correlacion_bitcoin | Correlación de Pearson entre retornos de una moneda y Bitcoin en horas coincidentes |
| desviacion_pct | `(precio_usd / 1 - 1) × 100`, para USD Coin |
| desviacion_absoluta_pct | Valor absoluto de la desviación respecto a 1 USD |

El ranking de volatilidad compara semanas de lunes a domingo
con 168 retornos disponibles.

El umbral de 0,1 % para USD Coin es una decisión descriptiva
del ejercicio, no una regla oficial del proveedor.
