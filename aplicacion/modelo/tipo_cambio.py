# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Tipo de cambio EUR/USD en tiempo real y marca temporal de cada lectura (Práctica 3, Ej1)
import warnings
from datetime import datetime

import yfinance as yf

from modelo import config

# Último EUR/USD leído correctamente: si Yahoo falla en un micro-lote se reutiliza (mejor el valor de hace
# unos segundos que un hueco en los datos). Solo es None si nunca se ha podido leer.
_ultimo_valor = None


def obtener_eurusd():
    # Ej1-a: devuelve el último precio EUR/USD de Yahoo Finance (cuántos dólares vale un euro)
    global _ultimo_valor
    precio = None
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # las versiones nuevas de yfinance avisan de que fast_info quedará obsoleto
        try:
            precio = yf.Ticker(config.TICKER_EURUSD).fast_info["last_price"]
        except Exception:
            try:  # alternativa si fast_info falla o desaparece en una versión futura
                precio = yf.Ticker(config.TICKER_EURUSD).info.get("regularMarketPrice")
            except Exception:
                pass  # sin internet o Yahoo caído: se devuelve el último valor conocido
    if precio is not None and precio == precio and precio > 0:  # precio == precio descarta NaN
        _ultimo_valor = float(precio)
    return _ultimo_valor


def momento_actual():
    # Ej1-b: fecha (YYYY-MM-DD), hora (HH:MM:SS) y día de la semana (0 = lunes ... 6 = domingo) de la lectura.
    # Se toma un único now() para que los tres datos sean del mismo instante.
    ahora = datetime.now()
    return ahora.strftime("%Y-%m-%d"), ahora.strftime("%H:%M:%S"), ahora.weekday()
