"""
FASE 5: GUARDAR EN BASE (Load)

Funciones para escribir datos limpios en PostgreSQL
"""

import psycopg2
from psycopg2.extras import execute_batch
import pandas as pd
from datetime import datetime
from .config import DATABASE_URL, DEBUG

def conectar_bd(db_url: str = None) -> psycopg2.extensions.connection:
    """
    Conecta a PostgreSQL
    
    Returns:
        Conexión a la BD
    """
    if db_url is None:
        db_url = DATABASE_URL
    
    try:
        print(f"🔌 Conectando a BD...", end=" ")
        conn = psycopg2.connect(db_url)
        print("✅")
        return conn
    except Exception as e:
        print(f"❌ Error: {e}")
        raise

def cargar_datos(df: pd.DataFrame, tabla: str, conn: psycopg2.extensions.connection) -> dict:
    """
    Carga datos de un DataFrame a una tabla
    
    Args:
        df: DataFrame a cargar
        tabla: Nombre de la tabla
        conn: Conexión a BD
    
    Returns:
        Dict con {registros_cargados, registros_rechazados}
    """
    cargados = 0
    rechazados = 0
    
    try:
        cursor = conn.cursor()
        
        # Filtrar solo filas válidas
        df_validas = df[df.get("_valido", True)]
        
        print(f"📥 Cargando {len(df_validas)} filas a {tabla}...", end=" ")
        
        # Convertir DataFrame a tuplas para insert
        filas = [tuple(row) for row in df_validas.values]
        columnas = ", ".join(df_validas.columns)
        placeholders = ", ".join(["%s"] * len(df_validas.columns))
        
        sql = f"INSERT INTO {tabla} ({columnas}) VALUES ({placeholders})"
        
        execute_batch(cursor, sql, filas, page_size=100)
        conn.commit()
        
        cargados = len(df_validas)
        rechazados = len(df) - cargados
        
        print(f"✅ ({cargados} registros)")
        
        if rechazados > 0:
            print(f"   ⚠️  {rechazados} rechazados")
        
        cursor.close()
    
    except Exception as e:
        print(f"❌ Error: {e}")
        conn.rollback()
    
    return {"cargados": cargados, "rechazados": rechazados}

def registrar_carga(conn: psycopg2.extensions.connection, 
                   fuente: str, registros_cargados: int, registros_rechazados: int):
    """
    Registra la carga en la tabla 'carga'
    
    Args:
        conn: Conexión a BD
        fuente: Nombre de la fuente (ej: "google_sheets")
        registros_cargados: Cantidad de registros cargados
        registros_rechazados: Cantidad rechazados
    """
    try:
        cursor = conn.cursor()
        sql = """
            INSERT INTO carga (fuente, fecha_carga, registros_cargados, registros_rechazados)
            VALUES (%s, %s, %s, %s)
        """
        cursor.execute(sql, (fuente, datetime.now(), registros_cargados, registros_rechazados))
        conn.commit()
        cursor.close()
        
        print(f"📝 Carga registrada: {fuente}")
    
    except Exception as e:
        print(f"❌ Error registrando carga: {e}")

if __name__ == "__main__":
    print("=" * 60)
    print("FASE 5: GUARDAR EN BASE (Load)")
    print("=" * 60)
    print("(Se ejecutará en el pipeline ETL completo)")
