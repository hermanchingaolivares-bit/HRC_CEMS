# HRC-CEMS

Sistema de gestión de equipos médicos de la unidad de Ingeniería Clínica
del **Hospital Regional de Copiapó**.

El objetivo es una web en la LAN del hospital que muestre el inventario de equipos,
el estado de los mantenimientos y el análisis de fallas. Los datos se consolidan
desde las planillas que la unidad ya usa: un Google Sheet y un Excel de hojas de vida.

**Esta web no cambia cómo trabaja la unidad.** La digitación sigue siendo manual
en las fuentes de siempre. El sistema solo recopila, ordena y muestra.

---

## En qué va

Fases 1 y 2 terminadas: el proyecto está estructurado y la base de datos creada,
con sus 11 tablas. La fase 3 —traer los datos de las planillas— todavía no empieza.

El detalle está en [`AVANCES.md`](AVANCES.md).

---

## Cómo está armado

```
src/        El ETL: extracción, limpieza y carga
database/   Las 11 tablas de PostgreSQL
data/       Los datos en sus tres etapas
legacy/     Versiones anteriores, solo para consultar
```

La descripción completa está en [`ESTRUCTURA.md`](ESTRUCTURA.md).

---

## Poner en marcha una máquina nueva

Requiere **Python 3.11 o superior** y **PostgreSQL 18**.

Instalar las librerías:

```powershell
pip install -r requirements.txt
```

Crear la configuración a partir de la plantilla y rellenarla:

```powershell
copy .env.example .env
```

El `.env` necesita cuatro cosas: el ID del Google Sheet, la ruta al Excel de hojas
de vida en esta máquina, la contraseña de PostgreSQL y la ruta a las credenciales.

Además del `.env` hace falta `secrets/credentials.json`, que es una cuenta de servicio
de Google con permiso de lectura sobre el Sheet. Ninguno de los dos se sube a GitHub,
así que hay que crearlos en cada máquina.

Crear la base y aplicar el esquema:

```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -U postgres -c "CREATE DATABASE hrc_cems;"
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -U postgres -d hrc_cems -f database/schema.sql
```

Comprobar que todo quedó bien:

```powershell
python -m src.config
python -m database
```

El primero revisa el `.env` y que los archivos existan. El segundo cuenta las tablas:
tienen que ser 11.

---

## Documentos

- [`ETAPAS.md`](ETAPAS.md) — qué hace cada una de las siete etapas
- [`ESTRUCTURA.md`](ESTRUCTURA.md) — qué hay en el repositorio y para qué sirve
- [`AVANCES.md`](AVANCES.md) — en qué fase vamos y qué falta
- `legacy/HRC-CEMS-beta/ORIENTACION_PROYECTO.md` — diagnóstico del prototipo anterior
- `legacy/HRC-CEMS-beta/GUIA_BASES_DATOS.md` — por qué PostgreSQL

---

Herman Chingas Olivares · Ingeniería Clínica, Hospital Regional de Copiapó
