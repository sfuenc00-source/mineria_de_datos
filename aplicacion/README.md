# Aplicación IBEX-35 (Minería de Datos)

Proyecto de la asignatura Minería de Datos (GIDIA, Universidad de León) sobre cotizaciones del IBEX-35.
Autora: Sofía Fuentes Crespo · Noviembre de 2026

El proyecto tiene tres partes: la aplicación en PySpark que construye el lago de datos (Práctica 1),
el análisis y visualización de esos datos en Power BI (Práctica 2) y el aprendizaje no supervisado con
MLOps sobre la capa gold (Práctica 4).

## Estructura

| Ruta | Contenido |
|---|---|
| `main.py` | Punto de entrada de la aplicación. |
| `modelo/` | Acceso a datos y capas del lago: `yahoo.py`, `bronze.py`, `silver.py`, `gold.py`, `sentimiento.py`, `tablas_delta.py`, `config.py`. Práctica 4: `pipeline_ml.py`, `busqueda.py`, `experimentos.py`, `feature_store.py`, `estadistica.py`. |
| `controlador/` | Lógica de cada clase de la Práctica 1 (`clase1.py`, `clase2.py`, `clase3.py`) y de la Práctica 4 (`p4_clase1.py`, `p4_clase2.py`). |
| `vista/` | Salida por consola (`consola.py`). |
| `spark_session.py`, `db_connection.py` | Sesión de Spark y conexión. |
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
