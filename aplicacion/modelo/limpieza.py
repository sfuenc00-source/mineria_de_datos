# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Validación de las lecturas del flujo (Práctica 3, Ej5)
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from modelo import config


def marcar_calidad(lecturas: DataFrame) -> DataFrame:
    # Añade la columna Motivo: por qué se descarta cada lectura (nulo si es válida). Se aplica la primera
    # regla que falla, en este orden:
    #  1. ticker que no es del IBEX-35 (o sin ticker)
    #  2. algún valor nulo (llega "null" en los cuatro campos)
    #  3. precio o volumen imposibles (precio <= 0, volumen < 0)
    #  4. low mayor que high
    #  5. precio fuera del rango [low, high] (el precio medio de una actualización siempre cae dentro)
    #  6. lectura repetida (mismos valores para la misma empresa y día; se conserva la primera)
    por_valores = Window.partitionBy("Captura", "Date", "Ticker", "Price", "High", "Low", "Volume") \
                        .orderBy("MicroLote", "Orden")
    repetida = F.row_number().over(por_valores) > 1
    valores = ["Price", "High", "Low", "Volume"]
    algun_nulo = F.greatest(*[F.col(c).isNull().cast("int") for c in valores]) == 1
    motivo = (F.when(~F.coalesce(F.col("Ticker").isin(config.TICKERS_IBEX), F.lit(False)), "ticker desconocido")
              .when(algun_nulo, "valor nulo")
              .when((F.col("Price") <= 0) | (F.col("Volume") < 0), "precio o volumen imposibles")
              .when(F.col("Low") > F.col("High"), "low mayor que high")
              .when((F.col("Price") < F.col("Low")) | (F.col("Price") > F.col("High")), "precio fuera de low-high")
              .when(repetida, "lectura repetida"))
    return lecturas.withColumn("Motivo", motivo)


def separar(marcadas: DataFrame):
    # Devuelve (válidas, descartadas). Las válidas salen sin la columna Motivo.
    validas = marcadas.filter(F.col("Motivo").isNull()).drop("Motivo")
    descartadas = marcadas.filter(F.col("Motivo").isNotNull())
    return validas, descartadas


def resumen_por_motivo(marcadas: DataFrame) -> DataFrame:
    # Número de lecturas por motivo (el nulo agrupa las válidas, que se muestran como "valida")
    return (marcadas.withColumn("Motivo", F.coalesce(F.col("Motivo"), F.lit("valida")))
            .groupBy("Motivo").count().orderBy(F.desc("count")))
