# Etapas del proceso

Cómo se construye este proyecto, de principio a fin.

El trabajo está dividido en siete etapas. Cada una termina en algo que se puede
ver y comprobar, y ninguna empieza antes de que la anterior esté cerrada.
Ese es el criterio: **si no se puede verificar, la etapa no terminó.**

Este documento explica qué hace cada etapa. El avance concreto está en
[`AVANCES.md`](AVANCES.md) y la descripción del repositorio en
[`ESTRUCTURA.md`](ESTRUCTURA.md).

---

## Panorama

| | Etapa | Qué produce | Estado |
|---|---|---|---|
| 1 | Preparar el espacio | Proyecto estructurado y configurado | Terminada |
| 2 | Crear la base de datos | Base vacía con sus 11 tablas | Terminada |
| 3 | Preparar los datos | Copia cruda de todas las planillas | Pendiente |
| 4 | Limpiar y transformar | Datos normalizados y validados | Pendiente |
| 5 | Guardar en la base | Base poblada y consultable | Pendiente |
| 6 | Crear la web | Interfaz para ver los datos | Pendiente |
| 7 | Instalar en el servidor | Web disponible en la LAN | Pendiente |

Las etapas 3, 4 y 5 son las tres partes de un ETL: **extraer, transformar y cargar.**
Están separadas a propósito, para poder mirar el resultado de cada una antes de
pasar a la siguiente y saber exactamente dónde se rompió algo cuando se rompa.

---

# Etapa 1 · Preparar el espacio

**Terminada.**

## Para qué

Dejar el proyecto en un estado donde se pueda empezar a escribir código sin tener
que decidir nada más: dónde va cada cosa, de dónde salen las credenciales, qué
librerías hacen falta.

## Qué se hizo

Se partió de cero. El proyecto anterior había crecido con carpetas y patrones que
ya nadie recordaba para qué servían, así que se archivó completo en `legacy/HRC-CEMS-beta/` y se
armó una estructura nueva con solo lo necesario.

Se definieron cinco carpetas y nada más: `src/` para el código, `database/` para la
base, `data/` para los datos en sus tres etapas, `secrets/` para las credenciales y
`legacy/` para consultar cómo se resolvían antes las cosas.

Se creó la configuración en un solo lugar. El archivo `.env` guarda lo que cambia
de una máquina a otra —la ruta al Excel, la contraseña de PostgreSQL, el ID del
Google Sheet— y `src/config.py` es el único módulo que lo lee. Todo el resto del
código le pide la configuración a él. Así, cuando el proyecto pase al PC del
hospital, lo único que hay que tocar es el `.env`.

Se dejó `requirements.txt` con las nueve librerías que el proyecto realmente usa.

## Cómo se sabe que terminó

```powershell
python -m src.config
```

Imprime la configuración y avisa si falta algo o si un archivo no existe.

## Lo que se aprendió

El proyecto anterior se complicó por agregar estructura antes de necesitarla:
carpetas para pruebas que nunca se escribieron, para análisis que nunca se hizo,
para una web que todavía no empieza. La regla ahora es al revés: **la carpeta se
crea cuando hay algo que poner adentro.**

---

# Etapa 2 · Crear la base de datos

**Terminada.**

## Para qué

Tener el lugar donde van a vivir los datos, con las reglas que impiden que entre
basura. La base no es un depósito pasivo: es la que valida.

## El modelo

Once tablas en cuatro capas. El centro es **`equipo`**, una fila por unidad física,
y todo lo demás se conecta a ella por la **serie**, que es el identificador real del
equipo y lo único que aparece en todas las planillas de la unidad.

**Catálogos** — las listas de referencia: `tipo_equipo`, `servicio`, `personal_hrc`,
`proveedor` y `personal_proveedor`. Son las que dicen qué valores son válidos.
Se cargan primero porque el resto las necesita.

**Central** — `equipo`. Un equipo puede colgar de otro a través de `equipo_padre`,
que es como se representan los subequipos.

**Históricas** — lo que le pasa a cada equipo en el tiempo. `pmp` guarda la
programación del mantenimiento preventivo; `hoja_de_vida` unifica todos los eventos
—entregas, préstamos, órdenes de trabajo, capacitaciones— que hoy están repartidos
en ocho planillas distintas; `reporte_de_falla` registra las fallas con su análisis
de riesgo.

**Control** — `carga` y `rechazo`, la bitácora del ETL.

## Tres decisiones que vale la pena recordar

**Las claves foráneas apuntan a texto, no a números.** `equipo.servicio` guarda
`'UTI'`, no `3`. Lo normal en bases de datos es lo contrario, pero acá los datos
vienen de planillas donde la gente escribe nombres, no identificadores. Guardar el
nombre permite cargar los datos tal como vienen, sin una tabla de traducción en el
medio, y hace que las consultas se lean solas.

**La base calcula lo que se puede calcular.** El `im_total` de un tipo de equipo
—la suma de los cuatro factores de Fennigkoh y Smith— y el `rpn` de una falla
—severidad × ocurrencia × impacto— los calcula PostgreSQL solo. No se escriben a
mano, así que no pueden quedar desactualizados ni mal sumados.

**Las reglas están en la base, no en el código.** Una tenencia solo puede ser
`PROPIO`, `ARRIENDO` o `COMODATO`. Una severidad solo puede ir de 1 a 5. Un equipo
no puede apuntar a un servicio que no existe. Si un dato no cumple, PostgreSQL lo
rechaza y ese rechazo queda anotado en la tabla `rechazo` con su motivo. Eso es
justamente lo que se quiere: que el error salga a la luz para corregirlo **en la
planilla de origen**, que es donde vive el dato de verdad.

## Lo que quedó

El esquema tiene 11 tablas, 9 claves foráneas y 15 índices, y está en
`database/schema.sql`. Junto a él hay un `database/reset.sql` que vacía la base
cuando hay que partir de nuevo.

## Cómo se sabe que terminó

```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -U postgres -d hrc_cems -f database/schema.sql
```

La última línea dice `tablas_creadas | 11`.

Y desde Python:

```powershell
python -m database
```

## Lo que se aprendió

La base llegó a tener 13 tablas: quedaron mezcladas las del modelo actual con las
de un intento anterior que usaba otros nombres. El problema no fue el error en sí,
sino que **no había commit al cual volver.** De ahí en adelante: se cierra la etapa,
se hace commit, recién entonces se sigue.

---

# Etapas 3 a 7 · Lo que viene

## Etapa 3 · Preparar los datos

Traer los datos del Google Sheet y del Excel de hojas de vida **tal como están**,
sin corregir nada, y guardarlos en `data/raw/`.

No corregir es deliberado. Si una planilla trae una fecha mal escrita, esa fecha
mal escrita queda registrada. Así se puede comparar después contra el dato limpio
y saber qué transformó el proceso, en vez de descubrir meses más tarde que algo
se corrigió solo y nadie sabe qué era originalmente.

Termina cuando existen los archivos en `data/raw/` y se puede contar cuántas filas
trajo cada planilla.

## Etapa 4 · Limpiar y transformar

Tomar lo crudo y dejarlo en la forma que la base espera: espacios sobrantes fuera,
fechas al formato ISO, series y nombres de servicio unificados, filas incompletas
marcadas. El resultado va a `data/clean/`.

Acá está el trabajo real del proyecto. El mismo servicio aparece escrito de tres
formas distintas en tres planillas, y decidir cuál es la correcta no es un problema
de programación: es conocimiento de la unidad.

Termina cuando los archivos limpios se pueden abrir y revisar a ojo.

## Etapa 5 · Guardar en la base

Escribir lo limpio en PostgreSQL, en orden: primero los catálogos, después `equipo`,
al final las históricas. Lo que entra queda anotado en `carga`; lo que la base
rechaza queda en `rechazo` con el motivo.

Termina cuando `SELECT COUNT(*) FROM equipo` devuelve el número de equipos que la
unidad efectivamente tiene.

## Etapa 6 · Crear la web

Una aplicación Flask que **solo lee**. Listado de equipos, búsqueda por serie, ficha
de cada equipo con su historial completo.

Termina cuando se abre en el navegador y muestra datos reales.

## Etapa 7 · Instalar en el servidor

Poner todo en una máquina Windows del hospital y dejarla visible desde los demás PC
de la LAN. Incluye documentar cómo actualizarla, porque de eso depende que el
sistema siga vivo después.

Termina cuando alguien abre la dirección desde otro computador del hospital y la ve.

---

## Una nota sobre el alcance

Esta web **no cambia cómo trabaja la unidad.** Toda la digitación sigue siendo
manual en las planillas de siempre. El sistema recopila, ordena y muestra: no pide
que nadie cambie su forma de trabajar para que funcione.

Eso es una restricción deliberada, y conviene no perderla de vista cuando aparezca
la tentación de "ya que estamos, que también permita editar".
