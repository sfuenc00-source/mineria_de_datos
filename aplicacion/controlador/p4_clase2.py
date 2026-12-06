import sys

from spark_session import create_spark_session
from modelo import config, pipeline_ml, busqueda, experimentos, estadistica, tablas_delta
from vista import consola as vista

# Práctica 4, Clase 2: correlaciones (Ej6 a Ej8) y agrupación con KMeans y Gaussian Mixture (Ej9).
# Se trabaja sobre la capa gold. Los ejercicios 6 a 8 se comentan además en el informe PDF.


def _hechos(spark):
    # Tabla de hechos de la gold con las variables derivadas del Ej6
    hechos = tablas_delta.leer_delta(spark, config.RUTA_GOLD_HECHOS)
    return estadistica.anadir_variables_derivadas(hechos)


def _empresas(spark):
    return tablas_delta.leer_delta(spark, config.RUTA_GOLD_EMPRESAS)


def _ej6(spark):
    # Ej6
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej6")
    datos = _hechos(spark)
    vista.mostrar_mensaje("Variables derivadas Return, RangeLow y RangeOpen (primeras filas):")
    vista.mostrar_filas(datos.select("Ticker", "Date", "Open", "High", "Low", "Close", "Return", "RangeLow", "RangeOpen")
                        .orderBy("Date", "Ticker"), 5)
    columnas = config.COLUMNAS_CORRELACION
    n, matriz = estadistica.matriz_correlacion(datos, columnas)
    vista.mostrar_mensaje(f"Matriz de correlación de Pearson ({n} filas con las {len(columnas)} variables):")
    vista.mostrar_matriz(columnas, matriz)
    vista.mostrar_comentario(
        "Open, High, Low y Close tienen correlación 1,00 entre sí: son los cuatro precios de la misma acción en "
        "el mismo día y miden lo mismo (el nivel de precio), así que son redundantes. RangeLow y RangeOpen "
        "también (1,00): solo cambia el denominador (Low u Open, casi iguales). Apenas correlacionan con el "
        "resto Return (|r| <= 0,05 con todas) y Sentimiento (|r| <= 0,07). Volume está a medio camino: -0,24 con "
        "los precios (las acciones caras mueven menos títulos) y 0,16 con los rangos (más movimiento, más "
        "volumen). Para agrupar el comportamiento del día elijo Return (dirección y tamaño del movimiento) y "
        "RangeOpen (amplitud de la sesión): no son redundantes entre sí (r = -0,02) y no dependen del precio de "
        "la acción. Dejo fuera RangeLow (es RangeOpen), los precios (nivel de cada empresa, no comportamiento), "
        "Volume (refleja el tamaño de la empresa más que el día) y Sentimiento (casi no se relaciona con nada). "
        "El informe PDF desarrolla este análisis.",
        "Documentación de Spark MLlib (pyspark.ml.stat.Correlation)")


def _ej7(spark):
    # Ej7
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej7")
    datos = _hechos(spark)
    n, r = estadistica.correlacion(datos, "Sentimiento", "Return")
    vista.mostrar_mensaje(f"Correlación entre Sentimiento y Return (cada fila empresa-día, sin agrupar): r = {r:.4f} con {n} filas")
    vista.mostrar_comentario(
        "r = 0,0175 con 18.360 filas: la relación lineal entre el sentimiento del sector y el retorno del día "
        "de cada empresa es prácticamente nula (r al cuadrado = 0,0003: explica un 0,03 % de la variación del "
        "retorno). Con tantas filas hasta una correlación tan pequeña puede salir estadísticamente distinta de "
        "cero, pero no tiene relevancia práctica. Cada día pesa mucho el ruido propio de cada empresa y el "
        "sentimiento es el mismo para todas las del sector, así que a este nivel no se ve relación.",
        "Documentación de Spark (DataFrame.stat.corr)")


def _ej8(spark):
    # Ej8
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej8")
    datos = _hechos(spark)
    sector_mes = estadistica.agrupar_sector_mes(datos, _empresas(spark))
    vista.mostrar_mensaje(f"Tabla sector-mes: {sector_mes.count()} filas (una por sector y mes)")
    vista.mostrar_filas(sector_mes, 5)
    n_dia, r_dia = estadistica.correlacion(datos, "Sentimiento", "Return")
    n_mes, r_mes = estadistica.correlacion(sector_mes, "SentMedioMes", "RetMedioMes")
    vista.mostrar_mensaje(f"Correlación SentMedioMes - RetMedioMes: r = {r_mes:.4f} con {n_mes} sectores-mes")
    vista.mostrar_mensaje(f"Comparación con el Ej7 (por fila empresa-día): r = {r_dia:.4f} con {n_dia} filas")

    # Para responder si el sentimiento "predice" el retorno: el de un mes frente al retorno del mes siguiente
    con_siguiente = estadistica.anadir_mes_siguiente(sector_mes)
    n1, r1 = estadistica.correlacion(con_siguiente, "SentMedioMes", "RetMedioMesSiguiente")
    n2, r2 = estadistica.correlacion(con_siguiente, "RetMedioMes", "SentMedioMesSiguiente")
    vista.mostrar_mensaje(f"Sentimiento del mes -> retorno del mes siguiente: r = {r1:.4f} con {n1} sectores-mes")
    vista.mostrar_mensaje(f"Retorno del mes -> sentimiento del mes siguiente: r = {r2:.4f} con {n2} sectores-mes")
    vista.mostrar_comentario(
        "Al agrupar por sector y mes la correlación sube de 0,02 (Ej7) a 0,34 con 264 sectores-mes: promediar "
        "elimina el ruido del día a día de cada empresa y deja lo que se mueve junto durante el mes. Es una "
        "relación moderada (r al cuadrado = 0,12): los sectores y meses con más sentimiento tienden a tener más "
        "retorno medio. Sobre si lo predice o coincide: el sentimiento de un mes frente al retorno del mes "
        "siguiente da r = -0,01 y el retorno de un mes frente al sentimiento del siguiente r = 0,01, es decir, "
        "nada. La relación está dentro del mismo mes: coincide, no predice. Cautelas: son solo 264 puntos, parte "
        "de la correlación puede venir de que todos los sectores suben o bajan a la vez en un mismo mes (no lo he "
        "separado) y correlación no implica causalidad.",
        "Documentación de Spark (groupBy, agg y funciones de ventana)")


def _ej9(spark):
    # Ej9 (opcional)
    # Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
    vista.titulo("Ej9")
    pipeline_ml.fijar_semillas(config.SEMILLA_MODELO)
    columnas = config.COLUMNAS_EJ9
    datos = pipeline_ml.cargar_datos_mercado(_hechos(spark), columnas)
    empresas = _empresas(spark)
    vista.mostrar_mensaje(f"Datos: todas las empresas, variables {columnas} (escaladas con StandardScaler), {datos.count()} filas")

    for algoritmo, experimento in (("kmeans", config.EXPERIMENTO_EJ9_KMEANS), ("gmm", config.EXPERIMENTO_EJ9_GMM)):
        resultados = busqueda.probar_ks_completo(datos, columnas, experimento, algoritmo,
                                                 config.SEMILLA_MODELO, config.KS_EJ9, escalar=True)
        vista.mostrar_resultados_ks(algoritmo, resultados)
        mejor = min(resultados, key=lambda r: r["davies_bouldin"])
        vista.mostrar_mensaje(f"{algoritmo}: k = {mejor['k']} tiene el menor davies_bouldin ({mejor['davies_bouldin']:.4f})")

        # Perfil de cada cluster en las unidades originales y qué sectores caen en cada uno
        modelo = experimentos.cargar_modelo(mejor["run_id"])
        predicciones = modelo.transform(datos)
        if algoritmo == "gmm":
            vista.mostrar_mensaje(f"Pesos de mezcla del GMM: {[round(w, 3) for w in modelo.stages[-1].weights]}")
        vista.mostrar_filas(pipeline_ml.perfil_clusters(predicciones, columnas), mejor["k"])
        con_sector = predicciones.join(empresas.select("Ticker", "Sector"), "Ticker", "inner")
        vista.mostrar_mensaje(f"Sector frente a cluster ({algoritmo}, k = {mejor['k']}):")
        vista.mostrar_filas(con_sector.crosstab("Sector", "prediction").orderBy("Sector_prediction"), 20)
    vista.mostrar_comentario(
        "Objetivo A: separar días tranquilos de días volátiles, con su dirección, usando las variables no "
        "redundantes del Ej6 (Return y RangeOpen) escaladas con StandardScaler para que ninguna domine por su "
        "escala. Se prueban k = 2 a 5 con KMeans y con Gaussian Mixture, se evalúan con silhouette y con "
        "Davies-Bouldin (la otra métrica) y todo queda registrado en MLflow (un experimento por algoritmo, con "
        "la seed fija). KMeans con k = 3 es la mejor agrupación (Davies-Bouldin 0,76, silhouette 0,68): 14.085 "
        "días tranquilos (rango medio 1,6 %, retorno casi 0), 2.399 días volátiles de caída (retorno -2,4 %, "
        "rango 3,8 %) y 2.380 de subida (+2,4 %, rango 3,7 %). Los sectores se reparten de forma parecida en los "
        "tres clusters, así que la agrupación describe el día y no la empresa. Gaussian Mixture rinde peor en "
        "Davies-Bouldin (1,04 en su mejor k = 5): sus componentes se solapan, aunque da probabilidades de "
        "pertenencia y no solo una etiqueta. En una prueba previa con Volume incluido, un cluster de 846 filas "
        "con volumen enorme era sobre todo Financial Services (674): Volume describe el tamaño de la empresa, no "
        "el día, y por eso se descartó. Utilidad práctica: etiquetar cada día como tranquilo o volátil sirve "
        "para dimensionar el riesgo (stops y tamaño de posición), comparar rendimientos en cada régimen y "
        "filtrar días anómalos antes de analizar datos o entrenar otros modelos.",
        "Documentación de Spark MLlib (KMeans, GaussianMixture, StandardScaler) y de MLflow")


EJERCICIOS = {"ej6": _ej6, "ej7": _ej7, "ej8": _ej8, "ej9": _ej9}


def ejecutar(*partes):
    # Sin argumentos ejecuta del Ej6 al Ej9 en orden; con argumentos, solo esos (p. ej. "ej7")
    elegidos = [p.lower() for p in partes] or list(EJERCICIOS)
    desconocidos = [p for p in elegidos if p not in EJERCICIOS]
    if desconocidos:
        sys.exit(f"Ejercicio(s) desconocido(s): {desconocidos}. Opciones: {list(EJERCICIOS)}")

    spark = create_spark_session()
    # Pocos datos: con las 200 particiones de shuffle por defecto cada entrenamiento y cada métrica tardan mucho más
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    for nombre in elegidos:
        EJERCICIOS[nombre](spark)
    spark.stop()
