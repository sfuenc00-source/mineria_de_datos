# Aplicación IBEX-35 (Minería de Datos)

Proyecto de la asignatura Minería de Datos (GIDIA, Universidad de León) sobre cotizaciones del IBEX-35.
Autora: Sofía Fuentes Crespo · Noviembre de 2026

El proyecto tiene cuatro partes: la aplicación en PySpark que construye el lago de datos (Práctica 1),
el análisis y visualización de esos datos en Power BI (Práctica 2), el aprendizaje no supervisado con
MLOps sobre la capa gold (Práctica 4) y el procesamiento en tiempo real con Spark Streaming (Práctica 3).

## Estructura

| Ruta | Contenido |
|---|---|
| `main.py` | Punto de entrada de la aplicación. |
| `modelo/` | Acceso a datos y capas del lago: `yahoo.py`, `bronze.py`, `silver.py`, `gold.py`, `sentimiento.py`, `tablas_delta.py`, `config.py`. Práctica 4: `pipeline_ml.py`, `busqueda.py`, `experimentos.py`, `feature_store.py`, `estadistica.py`. Práctica 3: `tipo_cambio.py`, `simulador.py`, `streaming.py`, `sesion.py`, `limpieza.py`, `lago_streaming.py`. |
| `controlador/` | Lógica de cada clase de la Práctica 1 (`clase1.py`, `clase2.py`, `clase3.py`), de la Práctica 4 (`p4_clase1.py`, `p4_clase2.py`) y de la Práctica 3 (`p3_clase1.py`). |
| `vista/` | Salida por consola (`consola.py`). |
| `spark_session.py`, `db_connection.py` | Sesión de Spark y conexión. |
| `datos.py` | Simulador de cotizaciones en tiempo real del enunciado de la Práctica 3 (sin modificar). |
| `data/lake/` | Lago de datos en Delta: capas `bronze`, `silver` y `gold`. |
| `data/export/gold/` | Exportación en Parquet de la capa gold (`fact_cotizacion`, `dim_empresa`, `dim_fecha`). |
| `sentimiento_ibex.csv` | Datos de sentimiento. |
| `salida_*.txt` | Salidas de ejecución de la Práctica 1. |
| `Memoria_Practica1.pdf` | Memoria de la Práctica 1. |

## Práctica 1: aplicación PySpark

Arquitectura MVC (modelo, controlador, vista). Los datos pasan por las capas bronze, silver y gold
y la capa gold queda como modelo en estrella.

## Práctica 2: visualización con Power BI

| Archivo | Descripción |
|---|---|
| `practica2_ibex.pbix` | Informe de Power BI con modelo en estrella (`fact_cotizacion`, `dim_empresa`, `dim_fecha`, relaciones 1:* en una dirección) y dashboard de 4 páginas: Panorama, Evolución, Sentimiento y calendario, Riesgo y retorno. |
| `Memoria_Practica2.pdf` | Memoria de la Práctica 2: diseño, análisis global y por sector, conclusiones y declaración de uso de IA. |

El informe lee los Parquet de `data/export/gold`. Si se abre en otro equipo, hay que actualizar la ruta de origen en
Power Query (Transformar datos → Configuración del origen de datos).

## Práctica 4: aprendizaje no supervisado y MLOps con Spark

Se trabaja sobre la capa gold. Se sigue el mismo patrón MVC: la lógica va en funciones reutilizables del modelo
y el controlador de cada clase solo las llama y muestra los resultados.

| Archivo | Descripción |
|---|---|
| `modelo/pipeline_ml.py` | Pipeline de MLlib (VectorAssembler + KMeans), semillas y métricas (silhouette y Davies-Bouldin). |
| `modelo/busqueda.py` | Búsqueda del mejor k: a mano (Ej1) y con Hyperopt registrando cada intento en MLflow (Ej2). |
| `modelo/experimentos.py` | Utilidades de MLflow: experimentos, registro de runs, consulta ordenada por métrica y mejor run (Ej3 y Ej5). |
| `modelo/feature_store.py` | Feature store a mano: features versionadas (columna `version`) en `data/lake/features` (Ej4). |
| `modelo/estadistica.py` | Variables derivadas (Return, RangeLow, RangeOpen), matriz de Pearson, correlaciones y agrupación por sector y mes (Clase 2). |
| `controlador/p4_clase1.py` | Clase 1 (Ej1 a Ej5). |
| `controlador/p4_clase2.py` | Clase 2 (Ej6 a Ej9; el Ej9 es opcional: KMeans y Gaussian Mixture). |
| `Informe_Practica4.pdf` | Informe con la matriz de correlación y los comentarios de los Ej6 a Ej8 (más un apartado del Ej9). |

Cómo se ejecuta (desde la carpeta `aplicacion/`):

    python main.py p4_clase1          # Ej1 a Ej5
    python main.py p4_clase1 ej2      # solo un ejercicio
    python main.py p4_clase2          # Ej6 a Ej9
    python main.py p4_clase2 ej7      # solo un ejercicio

El historial de experimentos de MLflow se guarda en `mlruns/` al ejecutar (no se sube al repositorio).
Hace falta `pip install mlflow hyperopt` además de pyspark.

## Práctica 3: streaming en tiempo real con Spark (Clase 1)

Spark Streaming (StreamingContext y DStream) recibe por un socket las cotizaciones que envía `datos.py`, las
convierte en DataFrames y las integra en el lago de datos. Mismo patrón MVC: la lógica va en el modelo y el
controlador `p3_clase1.py` solo la llama y muestra los resultados.

| Archivo | Descripción |
|---|---|
| `modelo/tipo_cambio.py` | Ej1: tipo de cambio EUR/USD en tiempo real (yfinance) y fecha, hora y día de la semana de la lectura. |
| `modelo/streaming.py` | Ej2 y Ej3: StreamingContext, conexión por socket, detección de inactividad (micro-lotes vacíos), parada ordenada y paso de cada micro-lote a DataFrame guardado en bronze. |
| `modelo/simulador.py` | Arranca `datos.py` automáticamente (una vez por ejercicio que recibe el flujo). |
| `modelo/sesion.py` | Ej4: Open, High, Low, Close y Volume de cada empresa y día a partir de las lecturas. |
| `modelo/limpieza.py` | Ej5: validación de las lecturas (nulos, low mayor que high, precio fuera de rango, repetidas). |
| `modelo/lago_streaming.py` | Ej5: integración en silver y en la gold (fact_cotizacion con indicadores y dim_fecha). |
| `controlador/p3_clase1.py` | Clase 1 (Ej1 a Ej5; el Ej4 y el Ej5 son opcionales). |
| `Informe_Practica3.pdf` | Informe con la decisión de capas del medallón (Ej5). |

Capas del lago para los datos del flujo: `bronze/ibex_streaming` (todas las lecturas tal cual llegan, con las
erróneas), `silver/ibex_streaming` (lecturas válidas), la sesión diaria en `silver/ibex` y en
`gold/fact_cotizacion` (con `dim_fecha` ampliada). Las cargas son MERGE, así que repetir el Ej5 no duplica filas.

Cómo se ejecuta (desde la carpeta `aplicacion/`; hace falta `pip install yfinance` además de pyspark):

    python main.py p3_clase1          # Ej1 a Ej5 (arranca datos.py solo cuando hace falta)
    python main.py p3_clase1 ej3      # solo un ejercicio
    python main.py p3_clase1 manual   # sin arrancar datos.py: ejecutarlo a mano en otro terminal antes de cada ejercicio de streaming

`datos.py` solo acepta una conexión y no envía datos de forma indefinida (unos 70 s), por eso cada ejercicio que
recibe el flujo (Ej2 y Ej3) necesita su propio `datos.py`. El Ej4 y el Ej5 trabajan con la última captura
guardada en bronze (si no hay ninguna, reciben el flujo antes). El Ej5 modifica `silver/ibex` y la gold; para que
Power BI vea el nuevo día hay que volver a exportar la gold (`python main.py clase3 ej13`).
