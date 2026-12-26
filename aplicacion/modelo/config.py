# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Constantes de configuración de la aplicación
import os

from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, LongType, StringType, StructField, StructType
)

# Carpeta "aplicacion" (un nivel por encima de la carpeta modelo)
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def _ruta(*partes):
    # Barras normales (/) también en Windows: Spark y Delta las aceptan sin problemas
    return os.path.join(BASE_DIR, *partes).replace("\\", "/")

# Capa bronze del data lake (datos crudos)
RUTA_BRONZE_IBEX = _ruta("data", "lake", "bronze", "ibex")
RUTA_BRONZE_SENTIMIENTO = _ruta("data", "lake", "bronze", "sentimiento")

# Capa silver (datos limpios y tipados)
RUTA_SILVER_IBEX = _ruta("data", "lake", "silver", "ibex")
RUTA_SILVER_SENTIMIENTO = _ruta("data", "lake", "silver", "sentimiento")

# Dimensión de empresas (datos extra de Yahoo): cruda en bronze, corregida en silver
RUTA_BRONZE_EMPRESAS = _ruta("data", "lake", "bronze", "dim_empresa")
RUTA_SILVER_EMPRESAS = _ruta("data", "lake", "silver", "dim_empresa")

# Capa gold: modelo en estrella (una tabla Delta por carpeta)
RUTA_GOLD_HECHOS = _ruta("data", "lake", "gold", "fact_cotizacion")
RUTA_GOLD_EMPRESAS = _ruta("data", "lake", "gold", "dim_empresa")
RUTA_GOLD_FECHAS = _ruta("data", "lake", "gold", "dim_fecha")

# Exportación de la gold a Parquet para Power BI
RUTA_EXPORT_GOLD = _ruta("data", "export", "gold")

# CSV de sentimiento por sector (entregado con la práctica)
RUTA_CSV_SENTIMIENTO = _ruta("sentimiento_ibex.csv")
SEPARADOR_CSV = ";"  # el CSV viene separado por punto y coma (Fecha;Sector;Sentimiento)

# Últimos 2 años; el último día es el 1 de octubre de 2026.
# yfinance trata "end" como EXCLUSIVO, así que se pone el día siguiente.
FECHA_INICIO = "2024-10-01"
FECHA_FIN = "2026-10-02"

# Clase 2 (Ej4): descargar hasta hoy, 20 de octubre de 2026 (de nuevo el final es exclusivo)
FECHA_FIN_HOY = "2026-10-21"

# Tickers del IBEX-35 (los mismos de la práctica 0)
TICKERS_IBEX = [
    "IBE.MC", "REP.MC", "NTGY.MC", "ELE.MC", "ENG.MC", "RED.MC", "SAN.MC",
    "BBVA.MC", "CABK.MC", "BKT.MC", "SAB.MC", "UNI.MC", "MAP.MC", "ACS.MC",
    "ANA.MC", "ANE.MC", "ACX.MC", "MTS.MC", "SCYR.MC", "CLNX.MC", "TEF.MC",
    "AENA.MC", "FER.MC", "ITX.MC", "AMS.MC", "IAG.MC", "GRF.MC", "FDR.MC",
    "SLR.MC", "ROVI.MC", "LOG.MC", "IDR.MC", "MEL.MC", "PUIG.MC", "COL.MC",
    "MRL.MC",
]

# Ej1-a: esquema explícito. El tercer argumento de StructField es "nullable".
ESQUEMA_HISTORICO = StructType([
    StructField("Date", DateType(), False),
    StructField("Open", DoubleType(), True),
    StructField("High", DoubleType(), True),
    StructField("Low", DoubleType(), True),
    StructField("Close", DoubleType(), True),
    StructField("Volume", IntegerType(), True),
    StructField("Ticker", StringType(), False),
    StructField("Dividends", DoubleType(), False),
    StructField("Stock_Splits", DoubleType(), False),
])

# Ej1-a: por qué cada columna admite (o no) nulos
COMENTARIOS_NULOS = {
    "Date": "NO admite nulos: es el día de la sesión, la clave temporal de cada fila.",
    "Open": "Admite nulos: Yahoo puede devolver NaN en sesiones con datos incompletos.",
    "High": "Admite nulos: igual que Open, un dato puede faltar en una sesión.",
    "Low": "Admite nulos: igual que Open, un dato puede faltar en una sesión.",
    "Close": "Admite nulos: igual que Open, un dato puede faltar en una sesión.",
    "Volume": "Admite nulos: hay días o activos en los que Yahoo no informa del volumen.",
    "Ticker": "NO admite nulos: identifica de qué activo es la fila; sin él no se sabe a qué empresa pertenece.",
    "Dividends": "NO admite nulos: se rellena con 0.0 cuando no hay dividendo ese día.",
    "Stock_Splits": "NO admite nulos: se rellena con 0.0 cuando no hay desdoblamiento ese día.",
}

# Ej8: traducción de sectores en español al nombre que usa Yahoo (claves en minúsculas y sin espacios sobrantes).
# Los nombres que ya están en inglés no se tocan, solo se normalizan.
SECTORES_ES_EN = {
    "materiales básicos": "Basic Materials", "materiales basicos": "Basic Materials",
    "servicios de comunicación": "Communication Services", "servicios de comunicacion": "Communication Services",
    "comunicaciones": "Communication Services",
    "consumo cíclico": "Consumer Cyclical", "consumo ciclico": "Consumer Cyclical",
    "consumo defensivo": "Consumer Defensive",
    "criptomonedas": "Crypto", "cripto": "Crypto",
    "energía": "Energy", "energia": "Energy",
    "servicios financieros": "Financial Services", "finanzas": "Financial Services",
    "salud": "Healthcare", "sanidad": "Healthcare",
    "industriales": "Industrials", "industria": "Industrials",
    "inmobiliario": "Real Estate", "bienes raíces": "Real Estate", "bienes raices": "Real Estate",
    "tecnología": "Technology", "tecnologia": "Technology",
    "servicios públicos": "Utilities", "servicios publicos": "Utilities",
}

# Ej7/Ej9: datos "del experto" que se guardan de Ticker.info (campos tal cual los da Yahoo)
ESQUEMA_EMPRESAS_BRONZE = StructType([
    StructField("Ticker", StringType(), False),
    StructField("longName", StringType(), True),
    StructField("sector", StringType(), True),
    StructField("industry", StringType(), True),
    StructField("country", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("marketCap", LongType(), True),
    StructField("beta", DoubleType(), True),
    StructField("trailingPE", DoubleType(), True),
    StructField("dividendYield", DoubleType(), True),
])

# ---------------------------------------------------------------------------
# Práctica 4: aprendizaje no supervisado y MLOps
# ---------------------------------------------------------------------------
# Semillas (hay dos fuentes de azar distintas y se fijan por separado)
SEMILLA_MODELO = 1    # seed de KMeans: fija la inicialización de los centroides
SEMILLA_HYPEROPT = 42  # rstate de Hyperopt: fija qué valores de k se prueban y en qué orden

# Datos del Ej1/Ej2: solo BBVA, Valor de Apertura (Open) y Valor de Cierre (Close) de la gold
TICKER_P4 = "BBVA.MC"
COLUMNAS_P4 = ["Open", "Close"]

# Búsqueda de k
K_MIN = 2
K_MAX = 8            # k = 2, 3, ..., 8 (7 valores, el enunciado pide al menos 5)
MAX_EVALS = 10       # intentos de Hyperopt

# MLflow: la información de experimentos y runs se guarda en local, en la carpeta mlruns
RUTA_MLRUNS = _ruta("mlruns")
EXPERIMENTO_EJ1 = "kmeans_BBVA_ej1"   # Ej1: k probados a mano
EXPERIMENTO_KMEANS = "kmeans_BBVA"    # Ej2: intentos de Hyperopt (algoritmo_empresa)

# Ej4: feature store hecho a mano (tabla Delta con clave Ticker, Date, las features y una columna version)
RUTA_FEATURES = _ruta("data", "lake", "features")
VERSION_FEATURES = 1
K_EJ4 = 6             # k elegido en el Ej1 y el Ej2

# Ej5: otra empresa de la gold (Santander) en un experimento distinto
TICKER_EJ5 = "SAN.MC"
EXPERIMENTO_EJ5 = "kmeans_SAN"

# ---------------------------------------------------------------------------
# Práctica 4, Clase 2: correlación, KMeans y Gaussian Mixture
# ---------------------------------------------------------------------------
# Ej6: variables de la matriz de correlación de Pearson
COLUMNAS_CORRELACION = ["Open", "High", "Low", "Close", "Volume", "Return", "RangeLow", "RangeOpen", "Sentimiento"]

# Ej9: variables NO redundantes elegidas a partir del Ej6 (el comportamiento del día, no el nivel de precio)
COLUMNAS_EJ9 = ["Return", "RangeOpen"]
KS_EJ9 = [2, 3, 4, 5]                      # valores de k a probar (el enunciado pide al menos tres)
EXPERIMENTO_EJ9_KMEANS = "kmeans_mercado"  # experimentos: algoritmo_datos
EXPERIMENTO_EJ9_GMM = "gmm_mercado"

# ---------------------------------------------------------------------------
# Práctica 3: streaming en tiempo real con Spark (Clase 1)
# ---------------------------------------------------------------------------
# Socket por el que datos.py envía las cotizaciones (una línea JSON por mensaje)
HOST_STREAMING = "localhost"
PUERTO_STREAMING = 8080

# Micro-lotes de 10 segundos (el simulador manda una ronda de empresas cada 3 s)
SEGUNDOS_MICROLOTE = 10

# Detección de inactividad: micro-lotes vacíos seguidos tras los cuales se da el flujo por terminado.
# Si todavía no ha llegado ningún dato se espera más, por si datos.py tarda en arrancar.
UMBRAL_VACIOS = 3
UMBRAL_VACIOS_INICIAL = 6

# Ej1: tipo de cambio EUR/USD de Yahoo Finance
TICKER_EURUSD = "EURUSD=X"

# Ej3: cada mensaje del flujo. Con el esquema fijado, los "null" de los datos erróneos pasan a ser nulos.
ESQUEMA_MENSAJE = StructType([
    StructField("ticker", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("volume", LongType(), True),
])

# Capas del lago para los datos del flujo: bronze = lecturas tal cual llegan (incluidas las erróneas),
# silver = lecturas validadas. La sesión diaria se integra en silver/ibex y en la gold (fact_cotizacion).
RUTA_BRONZE_STREAMING = _ruta("data", "lake", "bronze", "ibex_streaming")
RUTA_SILVER_STREAMING = _ruta("data", "lake", "silver", "ibex_streaming")

# Simulador de datos del enunciado (no se modifica): primero junto a main.py y si no, en la carpeta MD
RUTAS_SIMULADOR = [_ruta("datos.py"), _ruta("..", "..", "datos.py")]
