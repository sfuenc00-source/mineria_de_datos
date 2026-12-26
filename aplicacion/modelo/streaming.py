# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Spark Streaming: contexto, conexión por socket, detección de inactividad y paso de cada micro-lote
# a DataFrame (Práctica 3, Ej2 y Ej3)
from datetime import datetime

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.streaming import StreamingContext

from modelo import config, tablas_delta, tipo_cambio


class DetectorInactividad:
    # Cuenta los micro-lotes vacíos seguidos. Cuando llegan "umbral" seguidos se pide parar.
    # Antes del primer dato se usa un umbral mayor para dar tiempo a que arranque datos.py.
    def __init__(self, umbral=config.UMBRAL_VACIOS, umbral_inicial=config.UMBRAL_VACIOS_INICIAL):
        self.umbral = umbral
        self.umbral_inicial = umbral_inicial
        self.vacios_seguidos = 0
        self.micro_lotes = 0
        self.micro_lotes_con_datos = 0
        self.vacios_al_parar = 0
        self.parar = False

    def registrar(self, hay_datos):
        self.micro_lotes += 1
        if hay_datos:
            self.micro_lotes_con_datos += 1
            self.vacios_seguidos = 0
            return
        self.vacios_seguidos += 1
        limite = self.umbral if self.micro_lotes_con_datos else self.umbral_inicial
        if self.vacios_seguidos >= limite and not self.parar:
            self.parar = True
            self.vacios_al_parar = self.vacios_seguidos


def _silenciar_reconexion(spark):
    # Cuando datos.py termina de enviar y cierra el socket, el receiver intenta reconectarse cada 2 s hasta que
    # el detector para el contexto, y Spark escribe un error con toda su traza por cada intento. Es lo esperado
    # al acabar el flujo, así que se baja el nivel de ese logger (los demás errores se siguen viendo).
    try:
        jvm = spark.sparkContext._jvm
        jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
            "org.apache.spark.streaming.scheduler.ReceiverTracker", jvm.org.apache.logging.log4j.Level.OFF)
    except Exception:
        pass  # si esta versión de Spark no lo permite, solo se verán los mensajes de reconexión


def crear_contexto(spark, segundos=config.SEGUNDOS_MICROLOTE):
    # Ej2: StreamingContext sobre el SparkContext de la sesión; cada "segundos" se cierra un micro-lote
    spark.conf.set("spark.storage.replication", "1")  # como indica el enunciado
    spark.sparkContext.setLogLevel("ERROR")
    _silenciar_reconexion(spark)
    return StreamingContext(spark.sparkContext, segundos)


def conectar(ssc, host=config.HOST_STREAMING, puerto=config.PUERTO_STREAMING):
    # Ej2: DStream de líneas de texto recibidas por el socket. Sin réplica del bloque (MEMORY_AND_DISK en
    # vez de la opción por defecto, que replica x2) porque en local solo hay un nodo.
    return ssc.socketTextStream(host, puerto, storageLevel=StorageLevel.MEMORY_AND_DISK)


def ejecutar_hasta_inactividad(ssc, detector):
    # Ej2: start() empieza a recibir; en vez de awaitTermination() (que bloquea para siempre) se espera
    # de segundo en segundo y se mira la bandera del detector. La parada se hace desde el hilo principal
    # (nunca dentro de foreachRDD) y de forma ordenada (graceful) para cerrar bien la conexión.
    ssc.start()
    while not detector.parar:
        ssc.awaitTerminationOrTimeout(1)
    ssc.stop(stopSparkContext=False, stopGraceFully=True)


def contar_vacios(detector):
    # Ej2: función para foreachRDD que solo alimenta el detector
    def procesar(rdd):
        detector.registrar(not rdd.isEmpty())
    return procesar


def identificador_captura():
    # Una "captura" es una ejecución completa del flujo; sirve para separar unas ejecuciones de otras en bronze
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def lote_a_dataframe(spark, rdd, numero, captura):
    # Ej3: micro-lote (RDD de líneas JSON) -> DataFrame con los datos de la empresa más el momento de la
    # lectura y el EUR/USD de ese instante (se consulta una vez por micro-lote: todas sus lecturas
    # llegaron en los mismos pocos segundos).
    df = spark.read.schema(config.ESQUEMA_MENSAJE).json(rdd)
    # El id crece en el orden de llegada dentro del micro-lote; con (MicroLote, Orden) se sabe qué lectura fue antes
    df = df.withColumn("Orden", F.monotonically_increasing_id())
    fecha, hora, dia_semana = tipo_cambio.momento_actual()
    eurusd = tipo_cambio.obtener_eurusd()
    return df.select(
        F.col("ticker").alias("Ticker"),
        F.col("price").alias("Price"),
        F.col("high").alias("High"),
        F.col("low").alias("Low"),
        F.col("volume").alias("Volume"),
        F.lit(eurusd).cast("double").alias("EURUSD"),
        F.to_date(F.lit(fecha)).alias("Date"),
        F.lit(hora).alias("Hora"),
        F.lit(dia_semana).cast("int").alias("DiaSemana"),
        F.to_timestamp(F.lit(f"{fecha} {hora}")).alias("Timestamp"),
        F.lit(numero).cast("int").alias("MicroLote"),
        "Orden",
        F.lit(captura).alias("Captura"),
    )


def guardar_en_bronze(spark, detector, captura, ruta=config.RUTA_BRONZE_STREAMING, al_guardar=None):
    # Ej3: devuelve la función para foreachRDD. Cada micro-lote se convierte en DataFrame y se añade
    # a la tabla bronze DENTRO del foreachRDD: los bloques del receiver desaparecen al parar el contexto,
    # así que hay que consolidar los datos mientras el flujo está activo.
    estado = {"lote": 0}

    def procesar(rdd):
        if rdd.isEmpty():
            detector.registrar(False)
            return
        estado["lote"] += 1
        df = lote_a_dataframe(spark, rdd, estado["lote"], captura).persist()
        filas = df.count()
        tablas_delta.anadir_delta(df, ruta)
        eurusd = df.select("EURUSD").first()[0]
        df.unpersist()
        detector.registrar(True)
        if al_guardar:
            al_guardar(estado["lote"], filas, eurusd)

    return procesar
