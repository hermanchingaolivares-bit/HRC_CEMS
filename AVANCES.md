# Avances

Progreso del proyecto por fases.

Para entender qué hace cada fase, ver [`ETAPAS.md`](ETAPAS.md).
Para saber qué hay en el repositorio, ver [`ESTRUCTURA.md`](ESTRUCTURA.md).

**Fase actual: 2 — Crear la base de datos.** Terminada y commiteada.
Antes de abrir la fase 3 toca repasar lo hecho.

---

## Fase 1 · Preparar el espacio — terminada

- [x] Estructura de carpetas
- [x] `.env` con la configuración de esta máquina
- [x] `.env.example` como plantilla para el PC del hospital
- [x] `requirements.txt` con las 9 librerías que el proyecto usa
- [x] `secrets/credentials.json` en su lugar
- [x] Documentos: `README.md`, `ETAPAS.md`, `AVANCES.md`, `ESTRUCTURA.md`
- [x] `.gitignore`
- [x] Módulos de `src/` creados

Comprobación: `python -m src.config`

---

## Fase 2 · Crear la base de datos — terminada

- [x] Modelo diseñado: 11 tablas en cuatro capas
- [x] `database/schema.sql` con claves foráneas, reglas e índices
- [x] `database/reset.sql` para partir limpio cuando haga falta
- [x] Esquema aplicado sobre una base vacía
- [x] Verificado: 11 tablas
- [x] Commit en la rama `main` — `925f56d`

Comprobación: `python -m database` debe decir 11.

### Las 11 tablas

| Capa | Tabla | Qué guarda |
|---|---|---|
| Catálogo | `tipo_equipo` | Tipos de equipo, con categoría e índice de mantenimiento |
| Catálogo | `servicio` | Servicios del hospital |
| Catálogo | `personal_hrc` | Personal clínico, con su contacto |
| Catálogo | `proveedor` | Empresas que proveen y mantienen |
| Catálogo | `personal_proveedor` | Contactos dentro de cada proveedor |
| **Central** | **`equipo`** | **Una fila por equipo. Todo se une por la serie** |
| Histórica | `pmp` | Programación del mantenimiento preventivo |
| Histórica | `hoja_de_vida` | Todo lo que le pasó a cada equipo |
| Histórica | `reporte_de_falla` | Fallas, con severidad, ocurrencia, impacto y RPN |
| Control | `carga` | Qué se cargó, cuándo y cuánto entró |
| Control | `rechazo` | Lo que no pudo entrar, y por qué |

9 claves foráneas · 15 índices · 2 columnas calculadas por la base

---

## Fase 3 · Preparar los datos — no empezada

- [ ] `src/extraccion.py` escrito
- [ ] Probado contra el Google Sheet real
- [ ] Probado contra el Excel de hojas de vida
- [ ] Archivos crudos quedando en `data/raw/`
- [ ] Contadas las filas que trajo cada planilla

El archivo existe pero está vacío: se escribe cuando empiece la fase.

El Sheet se abre por su nombre, `EEMM`, así que no hace falta el
`GOOGLE_SHEETS_ID` para partir. Conviene completarlo igual más adelante:
el ID no cambia aunque alguien le cambie el nombre al archivo.

### Hojas que el proyecto anterior leía

`PMP` · `PMP IM>12` · `AE` · `AP` · `CS` · `CATASTRO` · `OT26` ·
`HDV IM≥12` · `AMFE EQUIPOS` · `IT`

El modelo nuevo además necesita `TIPO_EQUIPO` (antes `INDICES Y COSTOS`),
`DATOS_UNIDADES`, `AGENDA`, `DATOS_PERSONAL_CLINICO`, `DATOS_PROVEEDORES`,
`HDV ECER` y `GESTION DE FALLAS`. Por eso la extracción baja **todas** las
hojas del Sheet, no solo las diez de antes.

---

## Fase 4 · Limpiar y transformar — no empezada

- [x] `src/limpieza.py` con las funciones base
- [ ] Reglas de normalización de series
- [ ] Reglas de unificación de nombres de servicio
- [ ] Conversión de fechas al formato de la base
- [ ] Archivos limpios en `data/clean/`

---

## Fase 5 · Guardar en la base — no empezada

- [x] `src/carga.py` con las funciones base
- [ ] Carga de catálogos (van primero: el resto los necesita)
- [ ] Carga de `equipo`
- [ ] Carga de las tablas históricas
- [ ] Registro en `carga` y `rechazo`

---

## Fase 6 · Crear la web — no empezada

- [ ] Aplicación Flask mínima
- [ ] Listado de equipos
- [ ] Búsqueda por serie
- [ ] Ficha de cada equipo con su historial

---

## Fase 7 · Instalar en el servidor — no empezada

- [ ] Python y PostgreSQL en la máquina del hospital
- [ ] Código y configuración copiados
- [ ] Visible desde otros PC de la LAN
- [ ] Documentado cómo actualizarla

---

## Cómo continuar

Repasar la fase 2 antes de abrir la 3: revisar el `schema.sql` tabla por tabla
y comprobar que la base quedó como se espera.

```powershell
cd "C:\Users\herma\OneDrive\Escritorio\HRC-CEMS"
python -m database
```

La fase 3 se escribe parte por parte, no de una vez.

---

## Recordatorio

**Commit al cerrar cada fase.** La base llegó a tener 13 tablas mezcladas de dos
modelos distintos y no hubo forma de revertirlo, porque no había ningún commit
al cual volver.
