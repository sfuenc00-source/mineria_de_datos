# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Valores de sesión (Open, High, Low, Close, Volume) a partir de las lecturas del flujo (Práctica 3, Ej4)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def calcular_sesion(lecturas: DataFrame) -> DataFrame:
    # Ej4: una fila por empresa y día resumiendo todas sus lecturas.
    #  - Open: precio de la primera lectura del día; Close: precio de la última (por orden de llegada)
    #  - High: el máximo de los máximos; Low: el mínimo de los mínimos; Volume: suma de los volúmenes
    # Se ignoran las lecturas sin precio (nulos): max, min y sum ya los saltan y a min_by/max_by se les filtran.
    orden = F.struct("MicroLote", "Orden")
    con_precio = lecturas.filter(F.col("Price").isNotNull())
    return (con_precio.groupBy("Ticker", "Date")
            .agg(F.min_by("Price", orden).alias("Open"),
                 F.max("High").alias("High"),
                 F.min("Low").alias("Low"),
                 F.max_by("Price", orden).alias("Close"),
                 F.sum("Volume").alias("Volume"),
                 F.count(F.lit(1)).alias("Lecturas"))
            .orderBy("Ticker", "Date"))


def ultima_captura(lecturas: DataFrame) -> DataFrame:
    # Solo las lecturas de la última ejecución del flujo (bronze guarda todas las ejecuciones)
    ultima = lecturas.agg(F.max("Captura")).first()[0]
    return lecturas.filter(F.col("Captura") == ultima)
