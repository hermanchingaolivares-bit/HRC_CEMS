"""
FASE 3: PREPARAR DATOS (Extract)

Funciones para leer datos desde:
- Google Sheets (API + gspread)
- Excel local (openpyxl)

Los datos se guardan SIN MODIFICAR en data/raw/ para auditoría
"""

import gspread
import pandas as pd
from openpyxl import load_workbook
from pathlib import Path
from .config import GOOGLE_SHEETS_ID, GOOGLE_CREDENTIALS_PATH, EXCEL_HOJA_DE_VIDA_PATH, DATA_RAW, DEBUG

def leer_google_sheets(sheet_id: str = None) -> dict:
    """
    Lee todas las hojas del Google Sheet especificado
    
    Args:
        sheet_id: ID del Google Sheet (usa config si no se especifica)
    
    Returns:
        Dict con {nombre_hoja: dataframe}
    
    Ejemplo:
        datos = leer_google_sheets()
        for hoja, df in datos.items():
            print(f"{hoja}: {len(df)} filas")
    """
    if sheet_id is None:
        sheet_id = GOOGLE_SHEETS_ID
    
    if not sheet_id:
        raise ValueError("⚠️  GOOGLE_SHEETS_ID no configurado en .env")
    
    if not Path(GOOGLE_CREDENTIALS_PATH).exists():
        raise FileNotFoundError(f"⚠️  {GOOGLE_CREDENTIALS_PATH} no encontrado")
    
    print(f"📖 Conectando a Google Sheets ID: {sheet_id[:20]}...")
    
    try:
        gc = gspread.service_account(GOOGLE_CREDENTIALS_PATH)
        spreadsheet = gc.open_by_key(sheet_id)
        
        datos = {}
        for worksheet in spreadsheet.worksheets():
            nombre = worksheet.title
            print(f"   📄 Leyendo hoja: {nombre}...", end=" ")
            
            # Leer como dataframe manteniendo tipos de dato
            df = pd.DataFrame(worksheet.get_all_records())
            datos[nombre] = df
            print(f"✅ ({len(df)} filas)")
        
        return datos
    
    except Exception as e:
        print(f"❌ Error al leer Google Sheets: {e}")
        raise

def leer_excel_hojas_vida(ruta: str = None) -> pd.DataFrame:
    """
    Lee el Excel de hojas de vida
    
    Args:
        ruta: Ruta al archivo Excel (usa config si no se especifica)
    
    Returns:
        DataFrame con datos del Excel
    
    Ejemplo:
        df = leer_excel_hojas_vida()
        print(f"✅ {len(df)} registros cargados")
    """
    if ruta is None:
        ruta = EXCEL_HOJA_DE_VIDA_PATH
    
    ruta_path = Path(ruta)
    
    if not ruta_path.exists():
        raise FileNotFoundError(f"⚠️  {ruta} no encontrado")
    
    print(f"📖 Leyendo Excel: {ruta_path.name}...", end=" ")
    
    try:
        # Leer primera hoja por defecto
        df = pd.read_excel(ruta_path)
        print(f"✅ ({len(df)} filas)")
        return df
    
    except Exception as e:
        print(f"❌ Error al leer Excel: {e}")
        raise

def guardar_brutos(datos: dict, nombre_lote: str = "lote_001"):
    """
    Guarda los datos crudos en data/raw/ para auditoría
    
    Args:
        datos: Dict con {fuente: dataframe}
        nombre_lote: Prefijo para los archivos (ej: "lote_001")
    
    Ejemplo:
        guardar_brutos(
            {"google_sheets": df1, "excel_hojas_vida": df2},
            nombre_lote="lote_001"
        )
    """
    for fuente, df in datos.items():
        ruta = DATA_RAW / f"{nombre_lote}_{fuente}.csv"
        df.to_csv(ruta, index=False, encoding="utf-8")
        print(f"💾 Guardado: {ruta.name}")

if __name__ == "__main__":
    print("=" * 60)
    print("FASE 3: PREPARAR DATOS (Extract)")
    print("=" * 60)
    
    try:
        # Ejemplo: leer Google Sheets
        datos_google = leer_google_sheets()
        
        # Ejemplo: leer Excel
        datos_excel = leer_excel_hojas_vida()
        
        # Guardar brutos
        todos_los_datos = {
            **datos_google,
            "hojas_de_vida": datos_excel
        }
        guardar_brutos(todos_los_datos)
        
        print("\n✅ EXTRACCIÓN COMPLETA")
    
    except Exception as e:
        print(f"\n❌ Error en extracción: {e}")
