"""
Ayudas para trabajar con la base de datos.

El esquema se aplica con psql, no desde aqui:
    psql -U postgres -d hrc_cems -f database/schema.sql
"""

from contextlib import contextmanager

import psycopg2

from src.config import DATABASE_URL


@contextmanager
def conexion(url: str = None):
    """
    Abre una conexion a PostgreSQL y la cierra al terminar.

        from database import conexion

        with conexion() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM equipo")
            print(cur.fetchone()[0])
    """
    conn = psycopg2.connect(url or DATABASE_URL)
    try:
        yield conn
    finally:
        conn.close()


def contar_tablas():
    """Devuelve cuantas tablas hay en el esquema public. Deben ser 11."""
    with conexion() as conn:
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
        )
        return cur.fetchone()[0]


if __name__ == "__main__":
    total = contar_tablas()
    print(f"Tablas en la base: {total}")
    print("Correcto." if total == 11 else f"Se esperaban 11, hay {total}.")
