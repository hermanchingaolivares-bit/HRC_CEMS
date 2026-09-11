# Avances

Progreso del proyecto por fases.

Para entender qué hace cada fase, ver [`ETAPAS.md`](ETAPAS.md).
Para saber qué hay en el repositorio, ver [`ESTRUCTURA.md`](ESTRUCTURA.md).

**Fase actual: 3 — Preparar los datos.**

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
- [ ] Commit en la rama `main`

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

## Fase 3 · Preparar los datos — siguiente

- [x] `src/extraccion.py` escrito
- [ ] `GOOGLE_SHEETS_ID` completado en el `.env`
- [ ] Probado contra el Google Sheet real
- [ ] Probado contra el Excel de hojas de vida
- [ ] Archivos crudos quedando en `data/raw/`
- [ ] Contadas las filas que trajo cada planilla

El código está escrito pero **todavía no se ha ejecutado nunca**.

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

### 1. Commit de la fase 2

```powershell
cd "C:\Users\herma\OneDrive\Escritorio\HRC-CEMS"
git add .
git commit -m "Fase 2: base de datos con 11 tablas"
git push origin main
```

### 2. Completar el ID del Google Sheet

Está en la URL del Sheet, entre `/d/` y `/edit`. Va en el `.env`,
en la línea `GOOGLE_SHEETS_ID=`.

Para comprobar que quedó bien:

```powershell
python -m src.config
```

Debe decir "Configuración correcta".

### 3. Recién ahí, fase 3

Ejecutar la extracción y revisar qué archivos aparecen en `data/raw/`.

---

## Recordatorio

**Commit al cerrar cada fase.** La base llegó a tener 13 tablas mezcladas de dos
modelos distintos y no hubo forma de revertirlo, porque no había ningún commit
al cual volver.
