# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Integración de los datos del flujo en las capas del lago (Práctica 3, Ej5)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from modelo import config, gold, tablas_delta

# Una lectura se identifica por su ejecución (captura), su micro-lote y su orden de llegada
CONDICION_LECTURA = "d.Captura = n.Captura AND d.MicroLote = n.MicroLote AND d.Orden = n.Orden"


def existe_bronze(spark: SparkSession) -> bool:
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, config.RUTA_BRONZE_STREAMING)


def guardar_silver_lecturas(spark: SparkSession, validas: DataFrame):
    # Silver (lecturas): las lecturas validadas, una por mensaje. MERGE por identificador de lectura,
    # así que repetir el Ej5 sobre la misma captura no las duplica.
    tablas_delta.actualizar_o_insertar(spark, config.RUTA_SILVER_STREAMING, validas, CONDICION_LECTURA)


def sesion_como_silver(sesion: DataFrame) -> DataFrame:
    # La sesión diaria con el mismo esquema que silver/ibex (el flujo no trae dividendos ni splits: 0.0)
    return sesion.select(
        "Date", "Open", "High", "Low", "Close",
        F.col("Volume").cast("int").alias("Volume"),
        "Ticker",
        F.lit(0.0).alias("Dividends"),
        F.lit(0.0).alias("Stock_Splits"),
    )


def integrar_en_silver(spark: SparkSession, sesion: DataFrame):
    # Silver (diario): se añade la sesión al histórico de precios limpios. Si ese día y empresa ya estaban
    # (por una ejecución anterior) se actualizan, así que no se duplican.
    tablas_delta.actualizar_o_insertar(spark, config.RUTA_SILVER_IBEX, sesion_como_silver(sesion))


def integrar_en_gold(spark: SparkSession, sesion: DataFrame):
    # Gold: la sesión entra en fact_cotizacion con el mismo proceso de la Práctica 1 (sector y sentimiento
    # por left join), se recalculan los indicadores (la media móvil y la variación dependen de los días
    # anteriores) y se reconstruye dim_fecha para que cubra el calendario hasta el último día.
    nuevos_silver = sesion_como_silver(sesion)
    empresas = tablas_delta.leer_delta(spark, config.RUTA_SILVER_EMPRESAS)
    sentimiento = tablas_delta.leer_delta(spark, config.RUTA_SILVER_SENTIMIENTO)
    nuevos = gold.construir_hechos(nuevos_silver, empresas, sentimiento)

    actuales = tablas_delta.leer_delta(spark, config.RUTA_GOLD_HECHOS).select(*nuevos.columns)
    sin_repetidos = actuales.join(nuevos.select("Ticker", "Date"), ["Ticker", "Date"], "left_anti")
    hechos = sin_repetidos.unionByName(nuevos)
    # persist: se lee y se sobrescribe la misma tabla, así que primero se materializa el resultado
    con_indicadores = gold.anadir_indicadores(hechos).persist()
    con_indicadores.count()
    tablas_delta.guardar_delta(con_indicadores, config.RUTA_GOLD_HECHOS)
    tablas_delta.guardar_delta(gold.construir_dim_fecha(con_indicadores), config.RUTA_GOLD_FECHAS)
    con_indicadores.unpersist()
