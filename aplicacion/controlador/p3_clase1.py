import sys

from pyspark.sql import functions as F

from spark_session import create_spark_session
from modelo import (config, lago_streaming, limpieza, sesion, simulador, streaming, tablas_delta,
                    tipo_cambio)
from vista import consola as vista

# Práctica 3 (enunciado: streaming en tiempo real con Spark y Kafka), Clase 1: Spark Streaming con socket.
# datos.py envía las cotizaciones por el socket localhost:8080 y solo acepta una conexión, así que cada
# ejercicio que recibe el flujo (Ej2 y Ej3) arranca su propio datos.py. Con el argumento "manual" no se
# arranca: hay que ejecutar "python datos.py" en otro terminal justo antes de cada ejercicio.


def _ejecutar_flujo(spark, manual, detector, procesar, mostrar_lineas=False):
    # Arranca el simulador (salvo en modo manual), conecta el DStream y lo ejecuta hasta que se detecta
    # inactividad. Se usa tanto en el Ej2 como en el Ej3: solo cambia la función que procesa cada micro-lote.
    proceso = None
    if manual:
        vista.mostrar_mensaje("Modo manual: ejecuta 'python datos.py' en otro terminal.")
    else:
        proceso = simulador.arrancar()
        if proceso is None:
            vista.mostrar_mensaje("No se pudo arrancar datos.py (no se encuentra o el puerto 8080 sigue ocupado): si lo has lanzado tú en otro terminal, se usará ese.")
        else:
            vista.mostrar_mensaje("Simulador datos.py arrancado.")
    ssc = streaming.crear_contexto(spark)
    lineas = streaming.conectar(ssc)
    if mostrar_lineas:
        lineas.pprint()
    lineas.foreachRDD(procesar)
    try:
        streaming.ejecutar_hasta_inactividad(ssc, detector)
    except KeyboardInterrupt:
        ssc.stop(stopSparkContext=False, stopGraceFully=False)
        raise
    finally:
        simulador.detener(proceso)


def _capturar(spark, manual):
    # Recibe el flujo completo y guarda cada micro-lote en bronze. Devuelve (captura, detector).
    detector = streaming.DetectorInactividad()
    captura = streaming.identificador_captura()

    def informar(lote, filas, eurusd):
        valor = f"{eurusd:.4f}" if eurusd is not None else "no disponible"
        vista.mostrar_mensaje(f"Micro-lote {lote}: {filas} lecturas guardadas en bronze (EUR/USD = {valor})")

    procesar = streaming.guardar_en_bronze(spark, detector, captura, al_guardar=informar)
    _ejecutar_flujo(spark, manual, detector, procesar)
    return captura, detector


def _ultimas_lecturas(spark, manual):
    # Lecturas de la última captura de bronze; si todavía no hay ninguna (no se ha hecho el Ej3), se captura ahora
    if not lago_streaming.existe_bronze(spark):
        vista.mostrar_mensaje("Todavía no hay lecturas en bronze: se recibe el flujo (Ej3).")
        _capturar(spark, manual)
    bronze = tablas_delta.leer_delta(spark, config.RUTA_BRONZE_STREAMING)
    return sesion.ultima_captura(bronze).persist()


def _ej1(spark, manual):
    # Ej1
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej1")
    eurusd = tipo_cambio.obtener_eurusd()
    if eurusd is None:
        vista.mostrar_mensaje("EUR/USD: no se ha podido leer (¿sin conexión a Yahoo Finance?)")
    else:
        vista.mostrar_mensaje(f"EUR/USD en tiempo real: {eurusd:.5f} (1 euro = {eurusd:.5f} dólares)")
    fecha, hora, dia_semana = tipo_cambio.momento_actual()
    vista.mostrar_mensaje(f"Momento de la lectura: fecha = {fecha}, hora = {hora}, "
                          f"día de la semana = {dia_semana} (0 = lunes ... 6 = domingo)")
    vista.mostrar_comentario(
        "obtener_eurusd consulta con yfinance el símbolo EURUSD=X y devuelve fast_info['last_price'], el último "
        "precio negociado (el euro expresado en dólares). Si Yahoo no responde devuelve el último valor leído "
        "bien (o None si nunca se ha leído) para que un fallo de red no pare el flujo. momento_actual toma un "
        "solo datetime.now() y de él saca la fecha, la hora y weekday(), para que los tres datos sean del "
        "mismo instante. Las lecturas del simulador llegan en euros, así que el EUR/USD sirve para pasarlas a "
        "dólares cuando haga falta.",
        "Documentación de yfinance (Ticker.fast_info) y del módulo datetime")


def _ej2(spark, manual):
    # Ej2
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej2")
    detector = streaming.DetectorInactividad()
    _ejecutar_flujo(spark, manual, detector, streaming.contar_vacios(detector), mostrar_lineas=True)
    vista.mostrar_mensaje(f"Contexto detenido: {detector.micro_lotes} micro-lotes en total, "
                          f"{detector.micro_lotes_con_datos} con datos; se paró al detectar {detector.vacios_al_parar} "
                          f"micro-lotes vacíos seguidos (umbral = {config.UMBRAL_VACIOS})")
    vista.mostrar_comentario(
        "Spark no hace streaming puro sino micro-lotes: cada 10 segundos agrupa los mensajes llegados al socket "
        "en un RDD y lo procesa. pprint() es la operación de salida que enseña los primeros mensajes de cada "
        "micro-lote. Como el simulador envía una ronda de empresas cada 3 s y luego se calla, un contador de "
        f"micro-lotes vacíos seguidos da el flujo por inactivo al llegar a {config.UMBRAL_VACIOS} (antes del "
        f"primer dato se esperan hasta {config.UMBRAL_VACIOS_INICIAL}, por si datos.py tarda en arrancar). La "
        "parada se hace desde el hilo principal: foreachRDD solo levanta una bandera y el bucle con "
        "awaitTerminationOrTimeout(1) la comprueba cada segundo y llama a ssc.stop(stopSparkContext=False, "
        "stopGraceFully=True). Graceful termina de procesar lo recibido y cierra bien la conexión, y "
        "stopSparkContext=False deja viva la sesión de Spark para los ejercicios siguientes.",
        "Documentación de Spark Streaming (StreamingContext, DStream, socketTextStream)")


def _ej3(spark, manual):
    # Ej3
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej3")
    captura, detector = _capturar(spark, manual)
    bronze = tablas_delta.leer_delta(spark, config.RUTA_BRONZE_STREAMING)
    lecturas = bronze.filter(F.col("Captura") == captura).orderBy("MicroLote", "Orden")
    vista.mostrar_mensaje(f"Captura {captura}: {lecturas.count()} lecturas en {detector.micro_lotes_con_datos} "
                          f"micro-lotes con datos")
    vista.mostrar_esquema(lecturas)
    vista.mostrar_mensaje("Lecturas por empresa:")
    vista.mostrar_filas(lecturas.groupBy("Ticker").count().orderBy("Ticker"), 10)
    vista.mostrar_mensaje("Primeras lecturas recibidas:")
    vista.mostrar_filas(lecturas.select("Ticker", "Price", "High", "Low", "Volume", "EURUSD", "Date", "Hora",
                                        "DiaSemana", "MicroLote"), 12)
    nulos = lecturas.filter(F.col("Price").isNull()).count()
    vista.mostrar_mensaje(f"Lecturas con precio nulo (llegaron como \"null\"): {nulos}")
    vista.mostrar_comentario(
        "Cada micro-lote llega como un RDD de líneas JSON y se pasa a DataFrame con spark.read.schema(...).json(rdd): "
        "con el esquema fijado cada campo tiene su tipo y los \"null\" de los datos erróneos quedan como nulos. A "
        "cada lectura se le añaden la fecha, la hora, el día de la semana, el instante completo (Timestamp), el "
        "EUR/USD de ese momento, el número de micro-lote y su orden de llegada (Orden). El EUR/USD se consulta una "
        "vez por micro-lote y no por lectura: todas las de un micro-lote llegaron en los mismos pocos segundos y "
        "así no se hace una llamada a Yahoo por cada mensaje. Los datos se guardan en bronze (Delta) DENTRO del "
        "foreachRDD, mientras el flujo está activo: los bloques del receiver desaparecen al parar el contexto y "
        "leerlos después da el error BlockRDD ... after its blocks have been removed. Bronze guarda las lecturas "
        "tal cual llegan, errores incluidos, y cada ejecución lleva su identificador (Captura) para poder "
        "distinguirlas.",
        "Documentación de Spark Streaming (foreachRDD) y de Delta Lake")


def _ej4(spark, manual):
    # Ej4
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej4")
    lecturas = _ultimas_lecturas(spark, manual)
    resultado = sesion.calcular_sesion(lecturas)
    vista.mostrar_mensaje(f"Valores de sesión de {resultado.count()} empresas a partir de {lecturas.count()} "
                          f"lecturas (sin limpiar):")
    vista.mostrar_filas(resultado, 10)
    vista.mostrar_comentario(
        "calcular_sesion agrupa por empresa y día: Open es el precio de la primera lectura y Close el de la última "
        "(min_by y max_by ordenando por micro-lote y orden de llegada), High el máximo de los máximos, Low el "
        "mínimo de los mínimos y Volume la suma de los volúmenes. Las lecturas sin precio se ignoran. Con los datos "
        "sin limpiar el resultado se contamina: la primera lectura de cada empresa trae el low por encima del high "
        "y su precio no es el de apertura real, así que el Open sale mal, y la última lectura también es "
        "incoherente y desvía el Close. Por eso el Ej5 limpia antes de agregar.",
        "Documentación de Spark SQL (groupBy, min_by, max_by)")
    lecturas.unpersist()


def _ej5(spark, manual):
    # Ej5
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej5")
    lecturas = _ultimas_lecturas(spark, manual)
    marcadas = limpieza.marcar_calidad(lecturas).persist()
    validas, descartadas = limpieza.separar(marcadas)
    vista.mostrar_mensaje("Resultado de la validación de las lecturas:")
    vista.mostrar_filas(limpieza.resumen_por_motivo(marcadas), 10)
    vista.mostrar_mensaje("Algunas lecturas descartadas:")
    vista.mostrar_filas(descartadas.select("Ticker", "Price", "High", "Low", "Volume", "Motivo", "MicroLote")
                        .orderBy("MicroLote", "Ticker"), 8)

    # Silver: lecturas válidas, y sesión diaria dentro del histórico de precios limpios
    silver_antes = tablas_delta.leer_delta(spark, config.RUTA_SILVER_IBEX).count()
    lago_streaming.guardar_silver_lecturas(spark, validas)
    sesion_limpia = sesion.calcular_sesion(validas).persist()
    sesion_bruta = sesion.calcular_sesion(lecturas)
    lago_streaming.integrar_en_silver(spark, sesion_limpia)
    silver_despues = tablas_delta.leer_delta(spark, config.RUTA_SILVER_IBEX).count()

    # Gold: sesión dentro de fact_cotizacion (con indicadores) y dim_fecha ampliada
    gold_antes = tablas_delta.leer_delta(spark, config.RUTA_GOLD_HECHOS).count()
    lago_streaming.integrar_en_gold(spark, sesion_limpia)
    hechos = tablas_delta.leer_delta(spark, config.RUTA_GOLD_HECHOS)
    gold_despues = hechos.count()

    bronze_total = tablas_delta.leer_delta(spark, config.RUTA_BRONZE_STREAMING).count()
    silver_lecturas = tablas_delta.leer_delta(spark, config.RUTA_SILVER_STREAMING).count()
    vista.mostrar_mensaje(f"bronze/ibex_streaming: {bronze_total} lecturas en total ({lecturas.count()} en esta captura, "
                          f"{descartadas.count()} erróneas que se quedan solo aquí)")
    vista.mostrar_mensaje(f"silver/ibex_streaming: {silver_lecturas} lecturas válidas")
    vista.mostrar_mensaje(f"silver/ibex: {silver_antes} -> {silver_despues} filas (sesión diaria)")
    vista.mostrar_mensaje(f"gold/fact_cotizacion: {gold_antes} -> {gold_despues} filas")
    vista.mostrar_mensaje(f"gold/dim_fecha: {tablas_delta.leer_delta(spark, config.RUTA_GOLD_FECHAS).count()} días")

    vista.mostrar_mensaje("Sesión con los datos sin limpiar (Ej4) frente a la sesión con los datos validados:")
    comparacion = (sesion_bruta.select("Ticker", F.col("Open").alias("Open_sin_limpiar"),
                                       F.col("Close").alias("Close_sin_limpiar"))
                   .join(sesion_limpia.select("Ticker", F.col("Open").alias("Open_limpio"),
                                              F.col("Close").alias("Close_limpio"), "Lecturas"), "Ticker")
                   .orderBy("Ticker"))
    vista.mostrar_filas(comparacion, 10)
    vista.mostrar_mensaje("Última sesión de BBVA.MC en la gold (con los indicadores recalculados):")
    vista.mostrar_filas(hechos.filter(F.col("Ticker") == "BBVA.MC").orderBy(F.desc("Date")), 3)
    vista.mostrar_comentario(
        "Reglas de validación: ticker del IBEX-35, ningún valor nulo, precio y volumen positivos, low <= high, "
        "precio dentro de [low, high] y lectura no repetida. Se descartan en vez de repararlas: en la primera "
        "lectura de cada empresa parece que high y low están intercambiados, pero no se puede saber si el error "
        "es ese o el precio, así que inventar un valor contaminaría los datos. Decisión por capas (arquitectura de "
        "medallón): BRONZE guarda todas las lecturas tal cual llegan, erróneas incluidas, y no se modifica "
        "nunca: es la fuente de verdad, permite auditar qué llegó, cambiar las reglas y reprocesar. SILVER "
        "guarda las lecturas válidas (silver/ibex_streaming) y la sesión diaria calculada con ellas, que se "
        "añade al histórico de precios limpios (silver/ibex) con el mismo esquema (dividendos y splits a 0). GOLD "
        "integra esa sesión en fact_cotizacion con su sector y sentimiento (nulo si ese día no hay), recalcula "
        "los indicadores que dependen de los días anteriores (variación, media móvil) y amplía dim_fecha, de modo "
        "que Power BI vería el nuevo día tras volver a exportar la gold. Las cargas son MERGE por clave "
        "(lectura, o empresa y día), así que repetir el ejercicio no duplica filas, y las tablas Delta "
        "conservan el historial por si hay que volver atrás (time travel).",
        "Arquitectura de medallón (Databricks) y documentación de Delta Lake (MERGE)")
    marcadas.unpersist()
    sesion_limpia.unpersist()
    lecturas.unpersist()


EJERCICIOS = {"ej1": _ej1, "ej2": _ej2, "ej3": _ej3, "ej4": _ej4, "ej5": _ej5}


def ejecutar(*partes):
    # Sin argumentos ejecuta del Ej1 al Ej5 en orden; con argumentos, solo esos (p. ej. "ej3").
    # El argumento "manual" evita arrancar datos.py (hay que lanzarlo a mano antes de cada ejercicio de streaming).
    argumentos = [p.lower() for p in partes]
    manual = "manual" in argumentos
    elegidos = [p for p in argumentos if p != "manual"] or list(EJERCICIOS)
    desconocidos = [p for p in elegidos if p not in EJERCICIOS]
    if desconocidos:
        sys.exit(f"Ejercicio(s) desconocido(s): {desconocidos}. Opciones: {list(EJERCICIOS)} y 'manual'")

    spark = create_spark_session()
    # Pocos datos: con las 200 particiones de shuffle por defecto cada operación tardaría mucho más
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    for nombre in elegidos:
        EJERCICIOS[nombre](spark, manual)
    spark.stop()
