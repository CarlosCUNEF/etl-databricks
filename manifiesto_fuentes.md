# Manifiesto de fuentes · Proyecto ETL Flight Delays 2015

Responsable: Alejandro Alcázar (Jandro) · Revisa: Javi2
Última actualización: 2 dic 2026
Ubicación de los ficheros en Databricks: `/Volumes/workspace/etl_flights/raw/` (no se modifican nunca)

## 1. Dataset de origen

| Campo | Valor |
|---|---|
| Nombre | 2015 Flight Delays and Cancellations |
| Publicado en | Kaggle, cuenta `usdot` |
| Enlace | https://www.kaggle.com/datasets/usdot/flight-delays |
| Productor original | U.S. Department of Transportation (DOT), Bureau of Transportation Statistics (BTS) |
| Licencia | CC0: Public Domain (según la ficha de Kaggle) |
| Cobertura | Vuelos domésticos de EE. UU. operados por grandes aerolíneas, año 2015 |
| Fecha de descarga | 24 nov 2026 (copia del equipo). Jandro volvió a descargarlo el 2 dic 2026 y las cifras coinciden (ver sección 2) |
| Descargado por | _(confirmar quién hizo la descarga del 24 nov)_ |

## 2. Ficheros

| Fichero | Formato | Filas (sin cabecera) | Tamaño (bytes) | Tamaño | Columnas | Grano (una fila =) | Clave | Licencia |
|---|---|---|---|---|---|---|---|---|
| `flights.csv` | CSV, cabecera, separador `,` | 5.819.079 | 592.406.591 | 592 MB | 31 | Un vuelo programado | Compuesta: YEAR, MONTH, DAY, AIRLINE, FLIGHT_NUMBER, ORIGIN_AIRPORT, SCHEDULED_DEPARTURE (unicidad pendiente, la comprueba Chemi) | CC0 |
| `airports.csv` | CSV, cabecera, separador `,` | 322 | 23.867 | 24 KB | 7 | Un aeropuerto | `IATA_CODE` | CC0 |
| `airlines.csv` | CSV, cabecera, separador `,` | 14 | 359 | 359 B | 2 | Una aerolínea | `IATA_CODE` | CC0 |
| Tabla BTS de IDs de aeropuerto | _pendiente (Chemi)_ | _pendiente_ | _pendiente_ | _pendiente_ | _pendiente_ | Un ID de aeropuerto BTS (5 dígitos) | `AIRPORT_ID` | Dominio público (obra del Gobierno de EE. UU.) |

Verificado el 2 dic 2026 con la celda de la sección 5 sobre `/Volumes/workspace/etl_flights/raw/`: filas, bytes y número de columnas coinciden con la guía del equipo. Los tamaños en MB/KB son decimales (1 MB = 1.000.000 bytes); en MiB, `flights.csv` son 565. Bronze (Javi2) debe cuadrar con estas mismas filas.

## 3. Relaciones entre ficheros

Todas son muchos a uno:

- `flights.AIRLINE` → `airlines.IATA_CODE`
- `flights.ORIGIN_AIRPORT` → `airports.IATA_CODE`
- `flights.DESTINATION_AIRPORT` → `airports.IATA_CODE` (segunda unión con aeropuertos)
- Octubre (`MONTH = 10`): `ORIGIN_AIRPORT` y `DESTINATION_AIRPORT` traen IDs BTS de 5 dígitos → se traducen a IATA con la tabla BTS antes de unir con `airports`.

## 4. Fuente adicional: tabla BTS para octubre (pendiente)

La rellena Chemi cuando tenga el fichero. Datos a completar:

| Campo | Valor |
|---|---|
| Nombre de la tabla | _(p. ej. Master Coordinate o L_AIRPORT_ID)_ |
| Enlace de descarga | _(URL exacta de transtats.bts.gov)_ |
| Fecha de descarga | |
| Formato | |
| Filas | |
| Tamaño | |
| Columnas usadas | `AIRPORT_ID` → código IATA |
| Tabla Bronze | `bronze_airport_id_lookup` |

Nota para Chemi: la tabla `L_AIRPORT_ID` de TranStats solo da el ID y una descripción de texto ("Ciudad, ST: Nombre"), sin el código IATA. El código de 3 letras está en la tabla **Master Coordinate** de *Aviation Support Tables* (https://transtats.bts.gov/tables.asp?qo_vq=IMI). Esa tabla es histórica: un mismo `AIRPORT_ID` puede tener varias filas, así que habrá que quedarse con la vigente en 2015 antes de unir. Sin comprobar todavía con el fichero real.

## 5. Celda de verificación (ejecutar en Databricks)

Saca de los ficheros reales el tamaño en bytes, el número de filas y la cabecera de cada uno, para que las cifras de la sección 2 salgan de una celda ejecutada.

```python
%run ./00_config

import pandas as pd

RAW = "/Volumes/workspace/etl_flights/raw/"   # usar la constante de 00_config cuando exista
FICHEROS = ["flights.csv", "airports.csv", "airlines.csv"]

tamanos = {f.name: f.size for f in dbutils.fs.ls(RAW)}

filas = []
for nombre in FICHEROS:
    ruta = RAW + nombre
    lineas = spark.read.text(ruta)
    cabecera = lineas.first()[0]
    n_filas = lineas.count() - 1          # sin la cabecera
    filas.append({
        "fichero": nombre,
        "bytes": tamanos.get(nombre),
        "MB": round(tamanos.get(nombre, 0) / 1024**2, 1),
        "filas_sin_cabecera": n_filas,
        "n_columnas": len(cabecera.split(",")),
        "cabecera": cabecera,
    })

display(pd.DataFrame(filas))
```

Contar líneas con `spark.read.text` sirve aquí porque los tres ficheros no tienen saltos de línea dentro de los campos. Si Javi2 encuentra campos entrecomillados con saltos de línea, el conteo bueno es el de Bronze.

## 6. Registro de cambios

| Fecha | Quién | Cambio |
|---|---|---|
| 2 dic 2026 | Jandro | Primera versión con los tres CSV de Kaggle |
| 2 dic 2026 | Jandro | Filas, bytes y columnas verificados en Databricks |
| | Chemi | Añadir tabla BTS |
