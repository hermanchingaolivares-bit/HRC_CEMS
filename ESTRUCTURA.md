# Estructura del proyecto

Este documento describe **que hay en el repositorio y para que sirve cada cosa**.
No lleva historial de cambios: siempre refleja el estado actual.
El avance por fases se registra en `AVANCES.md`.

---

## Arbol

```
HRC-CEMS/
├── src/                  Codigo del ETL
│   ├── config.py         Lee el .env y lo expone al resto del codigo
│   ├── extraccion.py     Trae los datos de Google Sheets y del Excel
│   ├── limpieza.py       Normaliza, valida y deja los datos listos
│   ├── carga.py          Escribe los datos limpios en PostgreSQL
│   └── modelos.py        Forma que debe tener cada registro
│
├── database/             Base de datos
│   ├── schema.sql        Las 11 tablas, sus reglas y sus indices
│   ├── reset.sql         Borra todo y deja la base vacia
│   └── __init__.py       Abrir conexiones desde Python
│
├── data/                 Datos en sus tres etapas (no se suben a GitHub)
│   ├── raw/              Como vinieron, sin tocar
│   ├── clean/            Despues de normalizar y validar
│   └── processed/        Lo que efectivamente entro a la base
│
├── tests/                Pruebas (python -m pytest)
│
├── legacy/               Versiones anteriores. Solo para consultar
│   ├── HRC-CEMS-beta/    Prototipo anterior (web beta, scripts, planillas)
│   │   ├── Web ingeniera clinica/   La web beta (referencia de estilo)
│   │   ├── scripts/      Como se resolvieron antes las cosas
│   │   ├── data/         Datos del prototipo
│   │   ├── Planillas (Referencilaes)/   Los Excel de origen
│   │   └── *.md          Documentos de orientacion del prototipo
│   └── HRC-CEMS-1.0/     Archivos retirados de esta version (respaldos, duplicados)
│
├── secrets/              Credenciales (no se suben a GitHub)
│   └── credentials.json  Cuenta de servicio de Google
│
├── logs/                 Registros de ejecucion (no se suben a GitHub)
│
├── .env                  Configuracion real de esta maquina
├── .env.example          Plantilla del .env, esta si se sube
├── requirements.txt      Librerias de Python que hacen falta
├── README.md             Que es el proyecto y como partir
├── AVANCES.md            En que fase vamos y que falta
└── ESTRUCTURA.md         Este documento
```

---

## El flujo de datos

Los datos entran desde dos lugares: un **Google Sheet** con las planillas de la unidad
y un **Excel** con las hojas de vida de los equipos. Ninguno de los dos cambia por esta web,
porque la digitacion sigue siendo manual en las fuentes de siempre.

De ahi pasan por tres pasos, cada uno en su modulo y cada uno dejando su resultado
en una carpeta distinta de `data/`, para poder revisar en que punto se rompio algo:

**Extraccion** (`extraccion.py`) baja los datos tal como estan y los guarda en `data/raw/`:
un CSV por hoja del Sheet, un CSV por hoja del Excel en `data/raw/hojas_de_vida/` y el
conteo de filas en `data/raw/_resumen_extraccion.csv`.
Nada se corrige en este paso a proposito: si la planilla trae un error, ese error queda
registrado para poder corregirlo en el origen.

**Limpieza** (`limpieza.py`) toma lo de `data/raw/`, quita espacios sobrantes, convierte
las fechas al formato de la base, unifica los nombres de series y servicios, y marca
las filas que no cumplen. El resultado queda en `data/clean/`.

**Carga** (`carga.py`) escribe lo limpio en PostgreSQL. Lo que entra queda anotado en la
tabla `carga`; lo que la base rechaza queda en la tabla `rechazo` junto al motivo, para
saber que corregir sin tener que volver a abrir la planilla.

Al final, la **web** (fase 6) solo lee de la base. No escribe nada.

---

## La base de datos

Son 11 tablas en cuatro capas. La forma completa esta en `database/schema.sql`.

**Catalogos** — las listas de referencia: `tipo_equipo`, `servicio`, `personal_hrc`,
`proveedor`, `personal_proveedor`. Se cargan primero porque el resto las necesita.

**Central** — `equipo`, una fila por unidad fisica. Es el centro del modelo: todo lo demas
se conecta a ella a traves de la **serie**, que es el identificador real del equipo.
Un equipo puede colgar de otro (`equipo_padre`) cuando es un subequipo.

**Historicas** — lo que le pasa a cada equipo en el tiempo: `pmp` guarda la programacion
del mantenimiento preventivo, `hoja_de_vida` unifica todos los eventos (entregas, prestamos,
ordenes de trabajo, capacitaciones) y `reporte_de_falla` registra las fallas con su
analisis de riesgo.

**Control** — `carga` y `rechazo`, la bitacora del ETL.

Dos columnas las calcula la base sola y no se escriben a mano: `tipo_equipo.im_total`
(la suma de los cuatro factores de Fennigkoh y Smith) y `reporte_de_falla.rpn`
(severidad x ocurrencia x impacto).

Las claves foraneas apuntan a texto, no a numeros: `equipo.servicio` guarda `'UTI'`,
no `3`. Esto permite cargar los datos tal como vienen de las planillas y hace que las
consultas se lean solas.

---

## Convenciones

Todo el codigo esta en espanol: nombres de funciones, variables y comentarios.
Los nombres de tablas y columnas van en minuscula y con guion bajo (`hoja_de_vida`).
Los valores de las columnas con lista cerrada van en mayuscula (`PROPIO`, `EJECUTADO`).

`legacy/` es solo para leer. No se ejecuta, no se importa, no se corrige.
Esta ahi porque documenta las reglas del dominio que hay que volver a implementar.

Tres cosas nunca se suben a GitHub: `.env` (lleva la contrasena), `secrets/`
(las credenciales de Google) y el contenido de `data/` y `logs/`.
