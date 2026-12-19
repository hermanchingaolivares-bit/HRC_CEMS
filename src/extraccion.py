"""
ETAPA 3 | PREPARAR LOS DATOS (extraer)

Trae las dos fuentes tal como estan y las deja en data/raw/, sin corregir nada:

    Google Sheet "EEMM"          ->  data/raw/<hoja>.csv
    Excel de hojas de vida       ->  data/raw/hojas_de_vida/<hoja>.csv
    Resumen de la corrida        ->  data/raw/_resumen_extraccion.csv

Reglas (recuperadas del ETL del commit 1e7c470):

- El Sheet se lee SIEMPRE por la API y como texto, tal como se ve en pantalla.
  Nunca desde un archivo exportado: al exportar, las series numericas largas
  pasan a notacion cientifica y quedan corrompidas sin que se note.
- Se guarda la grilla completa desde la fila 1. No se decide aca cual es la
  fila de encabezado (Agenda, por ejemplo, lleva un titulo arriba): eso es
  trabajo de la limpieza.
- Una hoja vacia es un dato, no un error: queda en el resumen con 0 filas.
- El Excel se abre en solo lectura, para no bloquear a quien lo este editando.
  Si no se puede abrir, se lee una copia y queda anotado en el registro.
- data/raw/ es evidencia de la ultima corrida, no una fuente. Cada corrida
  reemplaza los archivos de la anterior.

Como correrlo (Windows, entorno conda "cems"), desde la raiz del proyecto:

    python -m src.extraccion                 # las dos fuentes
    python -m src.extraccion --solo google   # solo el Sheet
    python -m src.extraccion --solo excel    # solo el Excel

En Spyder basta con abrir este archivo y presionar F5 (corre las dos fuentes;
para correr una sola, cambiar FUENTES_POR_DEFECTO mas abajo).
"""

from __future__ import annotations

import argparse
import csv
import logging
import re
import shutil
import sys
import tempfile
import time
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime, time as hora
from pathlib import Path
from typing import Any, Iterable

# Permite correrlo con F5 en Spyder o como "python src/extraccion.py".
_RAIZ = Path(__file__).resolve().parent.parent
if str(_RAIZ) not in sys.path:
    sys.path.insert(0, str(_RAIZ))

from src import config  # noqa: E402

# Que fuentes corre F5 en Spyder. Opciones: ("google", "excel"), ("google",), ("excel",)
FUENTES_POR_DEFECTO = ("google", "excel")

# Solo lectura. El alcance de Drive hace falta para abrir el libro por su nombre.
ALCANCES_GOOGLE = (
    "https://www.googleapis.com/auth/spreadsheets.readonly",
    "https://www.googleapis.com/auth/drive.readonly",
)

CARPETA_HOJAS_DE_VIDA = "hojas_de_vida"
ARCHIVO_RESUMEN = "_resumen_extraccion.csv"

# Pausa entre hojas del Sheet: la API permite unas 60 lecturas por minuto.
PAUSA_ENTRE_HOJAS_S = 1.1

_registro = logging.getLogger("extraccion")


# ======================================================================
# Nombres de archivo
# ======================================================================


def nombre_de_archivo(hoja: str) -> str:
    """Nombre de archivo (sin extension) para una hoja.

    Tildes a ASCII, cada racha de caracteres no alfanumericos a un "_", sin
    "_" al inicio ni al final. La limpieza usa esta misma funcion: no copiarla.

        "PMP IM>12"               -> "PMP_IM_12"
        "HDV IM≥12"               -> "HDV_IM_12"
        "Datos_Personal Clínico"  -> "Datos_Personal_Clinico"
        "EQ. DE BAJA"             -> "EQ_DE_BAJA"
    """
    # Cada caracter se pasa a ASCII por separado: "í" -> "i", y un simbolo sin
    # equivalente ("≥") se vuelve separador en vez de desaparecer.
    ascii_ = "".join(
        unicodedata.normalize("NFKD", c).encode("ascii", "ignore").decode("ascii") or "_"
        for c in hoja
    )
    limpio = re.sub(r"[^A-Za-z0-9]+", "_", ascii_).strip("_")
    return limpio or "hoja_sin_nombre"


def _nombres_unicos(hojas: Iterable[str]) -> dict[str, str]:
    """Asigna a cada hoja un nombre de archivo sin choques.

    Si dos hojas dan el mismo nombre (pasa con hojas que solo difieren en un
    simbolo), la segunda lleva un sufijo _2, _3... y queda avisado. Windows no
    distingue mayusculas, asi que el choque se mira sin ellas.
    """
    asignados: dict[str, str] = {}
    usados: set[str] = set()
    for hoja in hojas:
        base = nombre_de_archivo(hoja)
        nombre, n = base, 1
        while nombre.lower() in usados:
            n += 1
            nombre = f"{base}_{n}"
        if nombre != base:
            _registro.warning("La hoja '%s' choca con otra; se guarda como %s.csv", hoja, nombre)
        usados.add(nombre.lower())
        asignados[hoja] = nombre
    return asignados


# ======================================================================
# Escritura comun
# ======================================================================


@dataclass
class HojaExtraida:
    """Una fila del resumen: que se bajo, de donde y cuanto."""

    fuente: str
    hoja: str
    archivo: str
    filas: int
    columnas: int


def _rellenar(filas: list[list[str]]) -> tuple[list[list[str]], int]:
    """Iguala el largo de las filas.

    Google y Excel recortan las celdas vacias del final, asi que las filas
    cortas son lo normal, no un error. Tambien se descartan las filas vacias
    del final, que no son datos sino formato sobrante.
    """
    while filas and not any(c.strip() for c in filas[-1]):
        filas.pop()
    ancho = max((len(f) for f in filas), default=0)
    return [f + [""] * (ancho - len(f)) for f in filas], ancho


def _escribir_csv(ruta: Path, filas: list[list[str]]) -> None:
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with ruta.open("w", encoding="utf-8", newline="") as salida:
        csv.writer(salida).writerows(filas)


def _limpiar_carpeta(carpeta: Path) -> None:
    """Borra los CSV de la corrida anterior, para que no queden hojas fantasma.

    No toca los archivos que empiezan con "_" (el resumen) ni las subcarpetas.
    """
    if carpeta.exists():
        for viejo in carpeta.glob("*.csv"):
            if not viejo.name.startswith("_"):
                viejo.unlink()


# ======================================================================
# Google Sheet
# ======================================================================


def abrir_libro_google() -> Any:
    """Abre el Sheet con la cuenta de servicio del .env (por ID, o por nombre)."""
    try:
        import gspread
    except ImportError as error:  # pragma: no cover - depende del entorno
        raise RuntimeError(
            "Falta la libreria gspread. En el Anaconda Prompt:\n"
            "    conda activate cems\n"
            "    pip install -r requirements.txt"
        ) from error

    credenciales = Path(config.GOOGLE_CREDENTIALS_PATH)
    if not credenciales.exists():
        raise FileNotFoundError(
            f"No se encuentra la credencial de Google en {credenciales}.\n"
            "Copia el JSON de la cuenta de servicio ahi, o corrige "
            "GOOGLE_CREDENTIALS_PATH en el .env."
        )

    cliente = gspread.service_account(
        filename=str(credenciales),
        scopes=list(ALCANCES_GOOGLE),
        http_client=gspread.BackOffHTTPClient,  # reintenta solo si Google pide esperar
    )
    if config.GOOGLE_SHEETS_ID:
        _registro.info("Abriendo el Sheet por ID %s...", config.GOOGLE_SHEETS_ID[:12])
        return cliente.open_by_key(config.GOOGLE_SHEETS_ID)
    _registro.info("Abriendo el Sheet por nombre '%s'...", config.GOOGLE_SHEETS_NOMBRE)
    return cliente.open(config.GOOGLE_SHEETS_NOMBRE)


def extraer_google(libro: Any = None, destino: Path | None = None) -> list[HojaExtraida]:
    """Baja TODAS las hojas del Sheet a data/raw/<hoja>.csv, como texto.

    `libro` y `destino` se pueden pasar para las pruebas; normalmente se
    dejan vacios.
    """
    libro = libro if libro is not None else abrir_libro_google()
    destino = destino or config.DATA_RAW
    destino.mkdir(parents=True, exist_ok=True)
    _limpiar_carpeta(destino)

    hojas = libro.worksheets()
    nombres = _nombres_unicos(h.title for h in hojas)
    _registro.info("El Sheet tiene %s hojas", len(hojas))

    resumen: list[HojaExtraida] = []
    for i, hoja in enumerate(hojas):
        if i:
            time.sleep(PAUSA_ENTRE_HOJAS_S)
        # get_all_values: todo como texto, tal como se ve en la planilla.
        valores = [[str(c) for c in fila] for fila in hoja.get_all_values()]
        filas, ancho = _rellenar(valores)
        archivo = destino / f"{nombres[hoja.title]}.csv"
        _escribir_csv(archivo, filas)
        resumen.append(
            HojaExtraida("google_sheets", hoja.title, _relativa(archivo, destino), len(filas), ancho)
        )
        _registro.info("  %-28s %6s filas x %3s columnas", hoja.title, len(filas), ancho)
    return resumen


# ======================================================================
# Excel de hojas de vida
# ======================================================================


def _como_texto(valor: Any) -> str:
    """Celda de Excel a texto, sin interpretar nada.

    Las fechas van en ISO (AAAA-MM-DD, y la hora solo si la tiene). Un numero
    entero guardado como 12.0 se escribe 12, para no inventar decimales.
    """
    if valor is None:
        return ""
    if isinstance(valor, datetime):
        return valor.date().isoformat() if valor.time() == hora(0) else valor.isoformat(sep=" ")
    if isinstance(valor, date):
        return valor.isoformat()
    if isinstance(valor, float) and valor.is_integer():
        return str(int(valor))
    return str(valor)


def abrir_libro_excel(ruta: Path) -> Any:
    """Abre el .xlsm en solo lectura, sin macros y con los valores calculados."""
    from openpyxl import load_workbook

    try:
        return load_workbook(ruta, read_only=True, data_only=True, keep_vba=False)
    except (OSError, PermissionError) as error:
        _registro.warning("No se pudo abrir %s directamente (%s). Se lee una copia.", ruta, error)
        copia = Path(tempfile.gettempdir()) / f"hrc_cems_{ruta.name}"
        shutil.copy2(ruta, copia)
        modificado = datetime.fromtimestamp(ruta.stat().st_mtime)
        _registro.warning(
            "Copia leida desde %s. El original se modifico por ultima vez el %s.",
            copia,
            modificado.strftime("%d-%m-%Y %H:%M"),
        )
        return load_workbook(copia, read_only=True, data_only=True, keep_vba=False)


def extraer_excel(ruta: Path | None = None, destino: Path | None = None) -> list[HojaExtraida]:
    """Baja cada hoja del Excel a data/raw/hojas_de_vida/<hoja>.csv.

    El libro tiene una hoja por equipo (unas 960) mas la hoja indice
    "EQUIPOS CRITICOS 2019". Se bajan todas: decidir cuales sirven es tarea
    de la limpieza.
    """
    ruta = Path(ruta) if ruta else config.EXCEL_HOJA_DE_VIDA_PATH
    if ruta is None:
        raise ValueError("EXCEL_HOJA_DE_VIDA_PATH esta vacio en el .env")
    if not ruta.exists():
        raise FileNotFoundError(
            f"No se encuentra el Excel de hojas de vida en {ruta}.\n"
            "Revisa EXCEL_HOJA_DE_VIDA_PATH en el .env (usa / o \\\\ en la ruta)."
        )

    base = destino or config.DATA_RAW
    carpeta = base / CARPETA_HOJAS_DE_VIDA
    carpeta.mkdir(parents=True, exist_ok=True)
    _limpiar_carpeta(carpeta)

    _registro.info("Leyendo %s ...", ruta)
    libro = abrir_libro_excel(ruta)
    try:
        nombres = _nombres_unicos(libro.sheetnames)
        resumen: list[HojaExtraida] = []
        for hoja in libro.worksheets:
            # Las hojas de grafico no tienen celdas.
            if not hasattr(hoja, "iter_rows"):
                continue
            valores = [[_como_texto(c) for c in fila] for fila in hoja.iter_rows(values_only=True)]
            filas, ancho = _rellenar(valores)
            archivo = carpeta / f"{nombres[hoja.title]}.csv"
            _escribir_csv(archivo, filas)
            resumen.append(
                HojaExtraida("excel_hojas_de_vida", hoja.title, _relativa(archivo, base), len(filas), ancho)
            )
    finally:
        libro.close()

    _registro.info(
        "Excel: %s hojas, %s filas en total", len(resumen), sum(h.filas for h in resumen)
    )
    return resumen


# ======================================================================
# Resumen y ejecucion
# ======================================================================


def _relativa(archivo: Path, base: Path) -> str:
    return archivo.relative_to(base).as_posix()


def guardar_resumen(resumen: list[HojaExtraida], destino: Path | None = None) -> Path:
    """Escribe el conteo de filas por hoja. Es lo que cierra la etapa 3."""
    destino = destino or config.DATA_RAW
    ruta = destino / ARCHIVO_RESUMEN
    encabezado = ["fuente", "hoja", "archivo", "filas", "columnas", "fecha_extraccion"]

    # Si se corrio una sola fuente, se conservan las filas de la otra.
    renovadas = {h.fuente for h in resumen}
    anteriores: list[list[str]] = []
    if ruta.exists():
        with ruta.open(encoding="utf-8", newline="") as entrada:
            anteriores = [f for f in list(csv.reader(entrada))[1:] if f and f[0] not in renovadas]

    sello = datetime.now().isoformat(sep=" ", timespec="seconds")
    nuevas = [[h.fuente, h.hoja, h.archivo, h.filas, h.columnas, sello] for h in resumen]
    _escribir_csv(ruta, [encabezado, *anteriores, *nuevas])
    return ruta


def _configurar_registro() -> Path:
    carpeta = _RAIZ / "logs"
    carpeta.mkdir(exist_ok=True)
    archivo = carpeta / f"extraccion_{datetime.now():%Y-%m-%d_%H%M%S}.log"
    raiz = logging.getLogger()
    raiz.setLevel(logging.INFO)
    # Los avisos de openpyxl (fechas fuera de rango, etc.) van al registro.
    logging.captureWarnings(True)
    for manejador in list(raiz.handlers):  # Spyder re-ejecuta en la misma consola
        raiz.removeHandler(manejador)
    formato = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S")
    for manejador in (logging.StreamHandler(sys.stdout), logging.FileHandler(archivo, encoding="utf-8")):
        manejador.setFormatter(formato)
        raiz.addHandler(manejador)
    return archivo


def extraer(fuentes: Iterable[str] = FUENTES_POR_DEFECTO) -> list[HojaExtraida]:
    """Corre la extraccion de las fuentes pedidas y deja el resumen.

    Si una fuente falla, la otra se corre igual y el error queda en el
    registro; al final se avisa cuales fallaron.
    """
    fuentes = tuple(fuentes)
    resumen: list[HojaExtraida] = []
    fallidas: list[str] = []
    pasos = {"google": extraer_google, "excel": extraer_excel}
    for fuente in fuentes:
        try:
            resumen += pasos[fuente]()
        except Exception:  # se informa y se sigue con la otra fuente
            _registro.exception("Fallo la extraccion de %s", fuente)
            fallidas.append(fuente)

    if resumen:
        ruta = guardar_resumen(resumen)
        _registro.info("Resumen en %s", ruta)
    for fuente in ("google_sheets", "excel_hojas_de_vida"):
        hojas = [h for h in resumen if h.fuente == fuente]
        if hojas:
            _registro.info(
                "%-20s %4s hojas  %8s filas", fuente, len(hojas), sum(h.filas for h in hojas)
            )
    if fallidas:
        raise RuntimeError(f"Fallo la extraccion de: {', '.join(fallidas)}. Ver el registro en logs/.")
    return resumen


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Etapa 3: baja el Sheet EEMM y el Excel de hojas de vida a data/raw/")
    parser.add_argument("--solo", choices=("google", "excel"), help="correr una sola fuente")
    args = parser.parse_args(argv)

    log = _configurar_registro()
    print("=" * 60)
    print("ETAPA 3 | Extraccion a data/raw/")
    print("=" * 60)
    try:
        extraer((args.solo,) if args.solo else FUENTES_POR_DEFECTO)
    except Exception as error:
        print(f"\nTermino con errores: {error}")
        print(f"Registro completo: {log}")
        return 1
    print(f"\nListo. Registro: {log}")
    return 0


if __name__ == "__main__":
    # En Spyder, F5 pasa sin argumentos y corre FUENTES_POR_DEFECTO.
    main(sys.argv[1:])
