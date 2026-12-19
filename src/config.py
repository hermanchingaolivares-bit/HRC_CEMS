"""
Configuracion del proyecto.

Lee el archivo .env de la raiz y expone sus valores como constantes.
Todo el resto del codigo pide la configuracion aca, nunca lee .env por su cuenta.

Para comprobar que esta bien configurado:
    python -m src.config
"""

import os
from pathlib import Path

from dotenv import load_dotenv

# --- Raiz del proyecto y carga del .env ---------------------
RAIZ = Path(__file__).resolve().parent.parent
load_dotenv(RAIZ / ".env")


# --- Google Sheets ------------------------------------------
GOOGLE_SHEETS_ID = os.getenv("GOOGLE_SHEETS_ID", "")
# Si no hay ID, el libro se abre por su nombre. El ID es mas seguro: no cambia
# aunque alguien le cambie el nombre al archivo.
GOOGLE_SHEETS_NOMBRE = os.getenv("GOOGLE_SHEETS_NOMBRE", "EEMM")
GOOGLE_CREDENTIALS_PATH = RAIZ / os.getenv(
    "GOOGLE_CREDENTIALS_PATH", "secrets/credentials.json"
)

# --- Excel de hojas de vida ---------------------------------
# None si el .env no la trae. Path("") seria "." y pareceria una ruta valida.
_excel = os.getenv("EXCEL_HOJA_DE_VIDA_PATH", "").strip().strip('"')
EXCEL_HOJA_DE_VIDA_PATH = Path(_excel) if _excel else None

# --- Base de datos ------------------------------------------
DATABASE_URL = os.getenv("DATABASE_URL", "")

# --- Carpetas de datos --------------------------------------
DATA_RAW = RAIZ / "data" / "raw"
DATA_CLEAN = RAIZ / "data" / "clean"
DATA_PROCESSED = RAIZ / "data" / "processed"

# --- General ------------------------------------------------
DEBUG = os.getenv("DEBUG", "False").strip().lower() == "true"


def verificar():
    """
    Revisa que la configuracion este completa y que los archivos existan.
    Devuelve True si todo esta en orden.
    """
    problemas = []

    if not GOOGLE_SHEETS_ID and not GOOGLE_SHEETS_NOMBRE:
        problemas.append("Falta GOOGLE_SHEETS_ID o GOOGLE_SHEETS_NOMBRE en .env")

    if not GOOGLE_CREDENTIALS_PATH.exists():
        problemas.append(f"No se encuentra {GOOGLE_CREDENTIALS_PATH}")

    if EXCEL_HOJA_DE_VIDA_PATH is None:
        problemas.append("EXCEL_HOJA_DE_VIDA_PATH esta vacio en .env")
    elif not EXCEL_HOJA_DE_VIDA_PATH.exists():
        problemas.append(f"No se encuentra el Excel: {EXCEL_HOJA_DE_VIDA_PATH}")

    if not DATABASE_URL:
        problemas.append("DATABASE_URL esta vacio en .env")
    elif not DATABASE_URL.startswith("postgresql://"):
        problemas.append("DATABASE_URL debe empezar con postgresql://")

    for carpeta in (DATA_RAW, DATA_CLEAN, DATA_PROCESSED):
        if not carpeta.exists():
            problemas.append(f"Falta la carpeta {carpeta}")

    if problemas:
        print("Configuracion incompleta:\n")
        for p in problemas:
            print(f"  - {p}")
        return False

    print("Configuracion correcta.")
    return True


if __name__ == "__main__":
    print(f"Raiz del proyecto : {RAIZ}")
    print(f"Google Sheets ID  : {GOOGLE_SHEETS_ID or '(vacio, se abre por nombre)'}")
    print(f"Google Sheets     : {GOOGLE_SHEETS_NOMBRE}")
    print(f"Credenciales      : {GOOGLE_CREDENTIALS_PATH}")
    print(f"Excel hojas vida  : {EXCEL_HOJA_DE_VIDA_PATH or '(vacio)'}")
    print(f"Base de datos     : {DATABASE_URL.split('@')[-1] if '@' in DATABASE_URL else '(vacio)'}")
    print(f"Debug             : {DEBUG}")
    print()
    verificar()
