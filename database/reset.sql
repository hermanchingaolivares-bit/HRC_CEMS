-- ============================================================
-- HRC-CEMS | RESET COMPLETO DE LA BASE DE DATOS
--
-- CUIDADO: Este script BORRA TODAS las tablas y sus datos.
-- Uso: cuando la base quedo inconsistente y hay que partir limpio.
--
-- Ejecutar:
--   psql -U postgres -d hrc_cems -f database/reset.sql
--   psql -U postgres -d hrc_cems -f database/schema.sql
-- ============================================================

-- Borra el esquema completo y lo vuelve a crear vacio.
-- Esto elimina tablas, vistas, indices, disparadores y secuencias.
DROP SCHEMA public CASCADE;
CREATE SCHEMA public;

-- Devuelve los permisos por defecto
GRANT ALL ON SCHEMA public TO postgres;
GRANT ALL ON SCHEMA public TO public;

-- Confirmacion: debe devolver 0 tablas
SELECT
    'Esquema limpio' AS estado,
    COUNT(*) AS tablas_restantes
FROM information_schema.tables
WHERE table_schema = 'public' AND table_type = 'BASE TABLE';
