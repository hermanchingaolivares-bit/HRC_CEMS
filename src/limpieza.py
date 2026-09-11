"""
FASE 4: LIMPIAR Y TRANSFORMAR (Transform)

Funciones para normalizar, validar y preparar datos para la BD
"""

import pandas as pd
from datetime import datetime
from .config import DATA_CLEAN, DEBUG

def normalizar_series(texto: str) -> str:
    """
    Normaliza una serie (quita espacios, convierte a mayúsculas)
    
    Ejemplo:
        "  ABC-123  " → "ABC-123"
    """
    if pd.isna(texto):
        return None
    return str(texto).strip().upper()

def normalizar_texto(texto: str) -> str:
    """
    Normaliza texto general
    
    Ejemplo:
        "  Monitor Cardíaco  " → "Monitor Cardíaco"
    """
    if pd.isna(texto):
        return None
    return str(texto).strip()

def normalizar_fechas(fecha_texto: str, formato_entrada: str = "%d/%m/%Y") -> str:
    """
    Convierte fechas a ISO (YYYY-MM-DD)
    
    Ejemplo:
        "25/12/2024" → "2024-12-25"
    """
    if pd.isna(fecha_texto):
        return None
    
    try:
        fecha_obj = datetime.strptime(str(fecha_texto).strip(), formato_entrada)
        return fecha_obj.strftime("%Y-%m-%d")
    except:
        return None

def validar_datos(df: pd.DataFrame, columnas_requeridas: list = None) -> pd.DataFrame:
    """
    Valida datos y marca filas con problemas
    
    Args:
        df: DataFrame a validar
        columnas_requeridas: Lista de columnas que no pueden ser nulas
    
    Returns:
        DataFrame con columna _valido (True/False)
    """
    if columnas_requeridas is None:
        columnas_requeridas = []
    
    # Crear columna de validación
    df["_valido"] = True
    
    # Marcar filas con datos faltantes
    for col in columnas_requeridas:
        if col in df.columns:
            df.loc[df[col].isna(), "_valido"] = False
    
    return df

def limpiar_lote(datos_brutos: dict) -> dict:
    """
    Limpia un lote completo de datos
    
    Args:
        datos_brutos: Dict {fuente: dataframe}
    
    Returns:
        Dict {fuente: dataframe_limpio}
    """
    datos_limpios = {}
    
    for fuente, df in datos_brutos.items():
        print(f"🧹 Limpiando {fuente}...")
        
        # Aplicar validaciones
        df_limpio = validar_datos(df)
        
        # Guardar
        ruta = DATA_CLEAN / f"limpio_{fuente}.csv"
        df_limpio.to_csv(ruta, index=False, encoding="utf-8")
        
        datos_limpios[fuente] = df_limpio
        
        filas_validas = df_limpio["_valido"].sum()
        filas_invalidas = len(df_limpio) - filas_validas
        
        print(f"   ✅ {filas_validas} filas válidas")
        if filas_invalidas > 0:
            print(f"   ⚠️  {filas_invalidas} filas con problemas")
    
    return datos_limpios

if __name__ == "__main__":
    print("=" * 60)
    print("FASE 4: LIMPIAR Y TRANSFORMAR (Transform)")
    print("=" * 60)
    print("(Se ejecutará en el pipeline ETL completo)")
