# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Variables derivadas y correlaciones (Práctica 4, Clase 2: Ej6 a Ej8)
import numpy as np
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def anadir_variables_derivadas(hechos: DataFrame) -> DataFrame:
    # Ej6: Return = (Close - Open) / Open, RangeLow = (High - Low) / Low, RangeOpen = (High - Low) / Open.
    # Son fracciones (0,01 = 1 %): Return es el retorno del día y los rangos miden lo que se mueve el precio
    # durante la sesión, sea cual sea el precio de la acción.
    return (hechos
            .withColumn("Return", (F.col("Close") - F.col("Open")) / F.col("Open"))
            .withColumn("RangeLow", (F.col("High") - F.col("Low")) / F.col("Low"))
            .withColumn("RangeOpen", (F.col("High") - F.col("Low")) / F.col("Open")))


def matriz_correlacion(datos: DataFrame, columnas):
    # Ej6: matriz de Pearson. Se combinan las columnas en un vector (VectorAssembler) y se usa
    # Correlation.corr. Las filas con algún nulo se quitan (VectorAssembler no admite nulos): aquí son las
    # cotizaciones sin sentimiento. Devuelve (filas usadas, matriz de NumPy).
    completos = datos.dropna(subset=list(columnas))
    vector = VectorAssembler(inputCols=list(columnas), outputCol="features").transform(completos)
    matriz = Correlation.corr(vector, "features").head()[0].toArray()
    return completos.count(), np.array(matriz)


def correlacion(datos: DataFrame, columna_a, columna_b):
    # Ej7 / Ej8: coeficiente de Pearson entre dos columnas (sin las filas con nulos). Devuelve (n, r).
    completos = datos.dropna(subset=[columna_a, columna_b])
    return completos.count(), float(completos.stat.corr(columna_a, columna_b))


def agrupar_sector_mes(datos: DataFrame, empresas: DataFrame) -> DataFrame:
    # Ej8: una fila por sector y mes. Todas las filas (empresa-día) del mismo sector y del mismo mes forman un
    # grupo, y de cada grupo se guarda la media del Return y la media del Sentimiento. El sector está en la
    # dimensión de empresas, no en la tabla de hechos, así que se cruzan por Ticker.
    con_sector = datos.join(empresas.select("Ticker", "Sector"), "Ticker", "inner")
    return (con_sector
            .withColumn("Mes", F.trunc("Date", "month"))
            .groupBy("Sector", "Mes")
            .agg(F.avg("Return").alias("RetMedioMes"), F.avg("Sentimiento").alias("SentMedioMes"))
            .orderBy("Sector", "Mes"))


def anadir_mes_siguiente(sector_mes: DataFrame) -> DataFrame:
    # Ej8 (extra para responder si el sentimiento "predice"): añade, en cada sector, los valores del mes
    # siguiente. Así se puede correlacionar el sentimiento de un mes con el retorno del mes que viene.
    por_sector = Window.partitionBy("Sector").orderBy("Mes")
    return (sector_mes
            .withColumn("RetMedioMesSiguiente", F.lead("RetMedioMes").over(por_sector))
            .withColumn("SentMedioMesSiguiente", F.lead("SentMedioMes").over(por_sector)))
