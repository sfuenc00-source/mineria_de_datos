# Uso de IA: Claude (Anthropic) me ayudó a escribir y corregir este código.
# Arranque automático del simulador datos.py del enunciado (no se modifica)
import os
import subprocess
import sys
import time

from modelo import config


def localizar():
    # Ruta de datos.py si existe en alguna de las carpetas esperadas; si no, None
    for ruta in config.RUTAS_SIMULADOR:
        ruta = os.path.normpath(ruta)
        if os.path.isfile(ruta):
            return ruta
    return None


def arrancar():
    # Lanza "python datos.py" en segundo plano (hace lo mismo que abrir otro terminal y ejecutarlo).
    # datos.py solo acepta UNA conexión y termina cuando acaba de enviar, así que hay que lanzarlo
    # de nuevo cada vez que se quiere recibir el flujo. Devuelve el proceso (o None si no se encuentra).
    ruta = localizar()
    if ruta is None:
        return None
    for intento in range(3):
        proceso = subprocess.Popen([sys.executable, ruta], cwd=os.path.dirname(ruta),
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(1.5)  # margen para que abra el socket antes de que Spark se conecte
        if proceso.poll() is None:
            return proceso
        # Terminó nada más arrancar: casi seguro que el puerto sigue ocupado (por el datos.py anterior, que
        # el sistema tarda un poco en liberar, o por uno lanzado a mano). Se espera y se reintenta; si era uno
        # lanzado a mano, Spark se conectará a ese.
        time.sleep(10)
    return None


def detener(proceso):
    # Cierra el simulador si sigue vivo (por ejemplo si se interrumpe el ejercicio)
    if proceso is not None and proceso.poll() is None:
        proceso.terminate()
        proceso.wait()
