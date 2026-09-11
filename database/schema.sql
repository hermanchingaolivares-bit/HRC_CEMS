-- ============================================================
-- HRC-CEMS | Esquema de la base de datos
-- Motor: PostgreSQL 18
--
-- 11 tablas en cuatro capas:
--   Catalogos (5) -> Central (1) -> Historicas (3) -> Control (2)
--
-- Las claves foraneas apuntan a texto (nombre / serie), no a id.
-- Esto permite cargar los datos tal como vienen de las planillas,
-- sin traducir a numeros internos.
--
-- El orden de creacion importa: una tabla no puede referenciar
-- otra que todavia no existe.
--
-- Ejecutar:  psql -U postgres -d hrc_cems -f database/schema.sql
-- ============================================================


-- ============================================================
-- CAPA 1 | CATALOGOS DE REFERENCIA
-- ============================================================

-- --- 1. tipo_equipo -----------------------------------------
-- Origen: hoja TIPO_EQUIPO (antes INDICES Y COSTOS)
CREATE TABLE IF NOT EXISTS tipo_equipo (
    id_tipo_equipo    serial   PRIMARY KEY,
    nombre            text     NOT NULL UNIQUE,
    categoria         text     NOT NULL,
    im_funcion        smallint,
    im_mantenimiento  smallint,
    im_riesgo_fisico  smallint,
    im_antecedentes   smallint,
    im_total          smallint GENERATED ALWAYS AS (
                          COALESCE(im_funcion, 0)
                        + COALESCE(im_mantenimiento, 0)
                        + COALESCE(im_riesgo_fisico, 0)
                        + COALESCE(im_antecedentes, 0)
                      ) STORED,
    vida_util_anios   smallint,
    fuente            text,

    CONSTRAINT tipo_equipo_categoria_valida
        CHECK (categoria IN ('CRITICO', 'RELEVANTE', 'IM_MAYOR_12'))
);

COMMENT ON TABLE  tipo_equipo IS
    'Tipo de equipo, no la unidad fisica. La categoria y el indice de mantenimiento son del tipo.';
COMMENT ON COLUMN tipo_equipo.im_total IS
    'Suma de los cuatro factores de Fennigkoh y Smith. La calcula la base, no se escribe a mano.';
COMMENT ON COLUMN tipo_equipo.fuente IS
    'De que planilla vino el registro.';


-- --- 2. servicio --------------------------------------------
-- Origen: DATOS_UNIDADES, AGENDA, CATASTRO
CREATE TABLE IF NOT EXISTS servicio (
    id_servicio  serial PRIMARY KEY,
    nombre       text   NOT NULL UNIQUE,
    fuente       text
);

COMMENT ON TABLE  servicio IS
    'Servicio del hospital donde esta el equipo. Ej: Cirugia, UTI, Radiologia, Pediatria.';
COMMENT ON COLUMN servicio.nombre IS
    'Nombre unificado entre las tres fuentes que nombran servicios.';


-- --- 3. personal_hrc ----------------------------------------
-- Origen: DATOS_PERSONAL_CLINICO, AGENDA
CREATE TABLE IF NOT EXISTS personal_hrc (
    id_personal_hrc  serial PRIMARY KEY,
    nombre           text   NOT NULL UNIQUE,
    servicio         text,
    cargo            text,
    correo           text,
    anexo            text,
    fuente           text,

    CONSTRAINT personal_hrc_servicio_fk
        FOREIGN KEY (servicio) REFERENCES servicio (nombre)
        ON UPDATE CASCADE ON DELETE SET NULL
);

COMMENT ON TABLE  personal_hrc IS
    'Personal clinico del hospital. El contacto sale de la agenda de la unidad.';
COMMENT ON COLUMN personal_hrc.correo IS
    'Vacio si la persona no esta en la agenda.';
COMMENT ON COLUMN personal_hrc.anexo IS
    'Vacio si la persona no esta en la agenda.';


-- --- 4. proveedor -------------------------------------------
-- Origen: DATOS_PROVEEDORES
CREATE TABLE IF NOT EXISTS proveedor (
    id_proveedor  serial PRIMARY KEY,
    nombre        text   NOT NULL UNIQUE,
    rut           text,
    direccion     text,
    fuente        text
);

COMMENT ON TABLE proveedor IS
    'Empresa externa que provee o mantiene equipos.';


-- --- 5. personal_proveedor ----------------------------------
-- Origen: DATOS_PROVEEDORES
CREATE TABLE IF NOT EXISTS personal_proveedor (
    id_personal_proveedor  serial PRIMARY KEY,
    nombre                 text   NOT NULL UNIQUE,
    proveedor              text,
    telefono               text,
    correo                 text,
    fuente                 text,

    CONSTRAINT personal_proveedor_proveedor_fk
        FOREIGN KEY (proveedor) REFERENCES proveedor (nombre)
        ON UPDATE CASCADE ON DELETE SET NULL
);

COMMENT ON TABLE personal_proveedor IS
    'Contacto dentro de una empresa proveedora. Mas adelante se suma el area de la empresa.';


-- ============================================================
-- CAPA 2 | TABLA CENTRAL
-- ============================================================

-- --- 6. equipo ----------------------------------------------
-- Origen: CATASTRO para los atributos.
--         PMP y PMP IM>12 solo para el nic, buscando por serie.
CREATE TABLE IF NOT EXISTS equipo (
    id_equipo         serial  PRIMARY KEY,
    serie             text    NOT NULL UNIQUE,
    tipo_equipo       text,
    servicio          text,
    nic               text,
    n_inventario      text,
    marca             text,
    modelo            text,
    fecha_catastro    date,
    responsable       text,
    sector            text,
    recinto           text,
    anio_adquisicion  smallint,
    origen            text,
    costo             numeric(12, 2),
    tenencia          text,
    equipo_padre      text,
    fuente            text,

    CONSTRAINT equipo_tenencia_valida
        CHECK (tenencia IN ('PROPIO', 'ARRIENDO', 'COMODATO')),

    CONSTRAINT equipo_tipo_equipo_fk
        FOREIGN KEY (tipo_equipo) REFERENCES tipo_equipo (nombre)
        ON UPDATE CASCADE ON DELETE SET NULL,

    CONSTRAINT equipo_servicio_fk
        FOREIGN KEY (servicio) REFERENCES servicio (nombre)
        ON UPDATE CASCADE ON DELETE SET NULL,

    CONSTRAINT equipo_padre_fk
        FOREIGN KEY (equipo_padre) REFERENCES equipo (serie)
        ON UPDATE CASCADE ON DELETE SET NULL
);

COMMENT ON TABLE  equipo IS
    'Centro del modelo. Una fila por unidad fisica de equipamiento medico.';
COMMENT ON COLUMN equipo.serie IS
    'Identificador real del equipo. Es lo que une todas las planillas.';
COMMENT ON COLUMN equipo.nic IS
    'Codigo que traen las hojas de PMP. Opcional.';
COMMENT ON COLUMN equipo.responsable IS
    'Quien levanto el catastro.';
COMMENT ON COLUMN equipo.sector IS
    'Edificio o ubicacion generica.';
COMMENT ON COLUMN equipo.recinto IS
    'Sala concreta dentro del sector.';
COMMENT ON COLUMN equipo.equipo_padre IS
    'Serie del equipo al que pertenece, cuando esta fila es un subequipo.';


-- ============================================================
-- CAPA 3 | HISTORIAL Y OPERACIONES
-- ============================================================

-- --- 7. pmp -------------------------------------------------
-- Origen: PMP y PMP IM>12, ya normalizadas a una sola forma.
CREATE TABLE IF NOT EXISTS pmp (
    id_pmp          serial   PRIMARY KEY,
    pmp             text,
    serie           text     NOT NULL,
    anio            smallint NOT NULL,
    semestre        smallint,
    frecuencia      numeric(3, 1),
    mes_programado  smallint,
    ejecutor        text,
    proveedor       text,
    situacion       text,
    fuente          text,

    CONSTRAINT pmp_semestre_valido
        CHECK (semestre IN (1, 2)),

    CONSTRAINT pmp_mes_valido
        CHECK (mes_programado BETWEEN 1 AND 12),

    CONSTRAINT pmp_ejecutor_valido
        CHECK (ejecutor IN ('INTERNO', 'EXTERNO', 'CONTRATO',
                            'CONVENIO', 'COMODATO', 'GARANTIA')),

    CONSTRAINT pmp_situacion_valida
        CHECK (situacion IN ('EJECUTADO', 'EJECUTADO_CO',
                             'NE_REPROGRAMACION', 'NE_NO_OPERATIVO',
                             'NE_SUGERIDO_BAJA', 'NE_SERVICIO_TECNICO',
                             'NE_NO_ENCONTRADO')),

    CONSTRAINT pmp_serie_fk
        FOREIGN KEY (serie) REFERENCES equipo (serie)
        ON UPDATE CASCADE ON DELETE CASCADE,

    CONSTRAINT pmp_proveedor_fk
        FOREIGN KEY (proveedor) REFERENCES proveedor (nombre)
        ON UPDATE CASCADE ON DELETE SET NULL
);

COMMENT ON TABLE  pmp IS
    'Programacion del mantenimiento preventivo. No lleva fecha de ejecucion: eso queda en hoja_de_vida.';
COMMENT ON COLUMN pmp.pmp IS
    'PMP_ANIO_SEMESTRE. Identifica el plan, no la fila.';
COMMENT ON COLUMN pmp.frecuencia IS
    'Mantenciones al anio: 1, 2, 3, 4. El 0.5 significa ano por medio.';
COMMENT ON COLUMN pmp.proveedor IS
    'Vacio cuando la mantencion la ejecuta EEMM.';
COMMENT ON COLUMN pmp.situacion IS
    'En la planilla PMP IM>12 esta columna se llama ESTADO.';


-- --- 8. hoja_de_vida ----------------------------------------
-- Origen: AE, AP, CS, OT26, el Excel de hojas de vida,
--         HDV ECER, HDV IM>=12 y GESTION DE FALLAS.
CREATE TABLE IF NOT EXISTS hoja_de_vida (
    id_hoja_de_vida  serial PRIMARY KEY,
    codigo           text   NOT NULL UNIQUE,
    fecha            date,
    evento           text,
    serie            text   NOT NULL,
    reporte          text,
    documento        text,
    responsable      text,
    fuente           text,

    CONSTRAINT hoja_de_vida_evento_valido
        CHECK (evento IN ('ENTREGA', 'PRESTAMO', 'SALIDA_SERVICIO_TECNICO',
                          'ORDEN_TRABAJO', 'INFORME_TECNICO', 'CAPACITACION',
                          'MANT_PREVENTIVO', 'MANT_CORRECTIVO', 'INSTALACION',
                          'RECEPCION', 'FALLA_REPORTADA')),

    CONSTRAINT hoja_de_vida_serie_fk
        FOREIGN KEY (serie) REFERENCES equipo (serie)
        ON UPDATE CASCADE ON DELETE CASCADE
);

COMMENT ON TABLE  hoja_de_vida IS
    'Todo lo que le paso a un equipo, unificado desde las ocho fuentes de eventos.';
COMMENT ON COLUMN hoja_de_vida.reporte IS
    'Texto libre de lo que paso.';
COMMENT ON COLUMN hoja_de_vida.documento IS
    'Correlativo del documento de respaldo.';
COMMENT ON COLUMN hoja_de_vida.responsable IS
    'Depende del origen: EEMM, servicio tecnico externo, el proveedor o quien figure en la HDV.';


-- --- 9. reporte_de_falla ------------------------------------
-- Origen: GESTION DE FALLAS
CREATE TABLE IF NOT EXISTS reporte_de_falla (
    id_reporte_de_falla  serial   PRIMARY KEY,
    codigo               text     NOT NULL UNIQUE,
    fecha                date,
    serie                text     NOT NULL,
    reporte              text,
    documento            text,
    severidad            smallint,
    ocurrencia           smallint,
    impacto              smallint,
    rpn                  integer  GENERATED ALWAYS AS (
                             COALESCE(severidad,  0)
                           * COALESCE(ocurrencia, 0)
                           * COALESCE(impacto,    0)
                         ) STORED,
    criticidad           text,
    estado               text,
    costo                numeric(12, 2),
    fuente               text,

    CONSTRAINT reporte_de_falla_severidad_valida
        CHECK (severidad BETWEEN 1 AND 5),
    CONSTRAINT reporte_de_falla_ocurrencia_valida
        CHECK (ocurrencia BETWEEN 1 AND 5),
    CONSTRAINT reporte_de_falla_impacto_valido
        CHECK (impacto BETWEEN 1 AND 5),

    CONSTRAINT reporte_de_falla_criticidad_valida
        CHECK (criticidad IN ('PRIORITARIA', 'MODERADA', 'BAJA', 'MUY_BAJA')),

    CONSTRAINT reporte_de_falla_estado_valido
        CHECK (estado IN ('SIN_GESTIONAR', 'SUBSANADO',
                          'DADO_DE_BAJA', 'DESESTIMADO')),

    CONSTRAINT reporte_de_falla_serie_fk
        FOREIGN KEY (serie) REFERENCES equipo (serie)
        ON UPDATE CASCADE ON DELETE CASCADE
);

COMMENT ON TABLE  reporte_de_falla IS
    'Falla reportada de un equipo, con su analisis de riesgo.';
COMMENT ON COLUMN reporte_de_falla.rpn IS
    'severidad x ocurrencia x impacto. Lo calcula la base, no se escribe a mano.';
COMMENT ON COLUMN reporte_de_falla.estado IS
    'Va de SIN_GESTIONAR a SUBSANADO. DADO_DE_BAJA y DESESTIMADO son salidas.';


-- ============================================================
-- CAPA 4 | CONTROL DE CARGA
-- ============================================================

-- --- 10. carga ----------------------------------------------
CREATE TABLE IF NOT EXISTS carga (
    id_carga              serial    PRIMARY KEY,
    fuente                text,
    fecha_carga           timestamp DEFAULT CURRENT_TIMESTAMP,
    registros_cargados    integer,
    registros_rechazados  integer
);

COMMENT ON TABLE carga IS
    'Bitacora del ETL: que se cargo, cuando y cuanto entro.';


-- --- 11. rechazo --------------------------------------------
CREATE TABLE IF NOT EXISTS rechazo (
    id_rechazo     serial    PRIMARY KEY,
    fuente         text,
    motivo         text,
    datos          text,
    fecha_rechazo  timestamp DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE  rechazo IS
    'Filas que el ETL no pudo cargar, con el motivo. Sirve para corregir la planilla de origen.';
COMMENT ON COLUMN rechazo.datos IS
    'La fila original, para poder revisarla sin volver a la planilla.';


-- ============================================================
-- INDICES
-- Se crean sobre las columnas por las que mas se busca y filtra.
-- ============================================================

CREATE INDEX IF NOT EXISTS idx_personal_hrc_servicio        ON personal_hrc (servicio);
CREATE INDEX IF NOT EXISTS idx_personal_proveedor_proveedor ON personal_proveedor (proveedor);

CREATE INDEX IF NOT EXISTS idx_equipo_tipo_equipo  ON equipo (tipo_equipo);
CREATE INDEX IF NOT EXISTS idx_equipo_servicio     ON equipo (servicio);
CREATE INDEX IF NOT EXISTS idx_equipo_padre        ON equipo (equipo_padre);

CREATE INDEX IF NOT EXISTS idx_pmp_serie           ON pmp (serie);
CREATE INDEX IF NOT EXISTS idx_pmp_periodo         ON pmp (anio, semestre);
CREATE INDEX IF NOT EXISTS idx_pmp_proveedor       ON pmp (proveedor);

CREATE INDEX IF NOT EXISTS idx_hdv_serie           ON hoja_de_vida (serie);
CREATE INDEX IF NOT EXISTS idx_hdv_fecha           ON hoja_de_vida (fecha);
CREATE INDEX IF NOT EXISTS idx_hdv_evento          ON hoja_de_vida (evento);

CREATE INDEX IF NOT EXISTS idx_falla_serie         ON reporte_de_falla (serie);
CREATE INDEX IF NOT EXISTS idx_falla_fecha         ON reporte_de_falla (fecha);
CREATE INDEX IF NOT EXISTS idx_falla_criticidad    ON reporte_de_falla (criticidad);
CREATE INDEX IF NOT EXISTS idx_falla_estado        ON reporte_de_falla (estado);


-- ============================================================
-- VERIFICACION
-- ============================================================

SELECT
    'Esquema aplicado' AS estado,
    COUNT(*)           AS tablas_creadas
FROM information_schema.tables
WHERE table_schema = 'public' AND table_type = 'BASE TABLE';
