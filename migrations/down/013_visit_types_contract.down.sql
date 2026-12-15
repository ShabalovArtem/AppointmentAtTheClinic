-- Web ЛР6, О6.1. Повернення версії N ПІСЛЯ кроку скорочення 013 (за межею простого відкату).
-- Лише послаблює обмеження - жоден рядок не змінюється й не видаляється, тож це не «знищення нових даних».
-- Після нього образ N знову може створювати записи (без типу); повернення вперед: нова версія,
-- `python -m app.backfill visit-types`, потім знову 013 (`docker compose run --rm migrate`).
--
--   docker compose exec -T postgres psql -U app -d app -v ON_ERROR_STOP=1 < migrations/down/013_visit_types_contract.down.sql

BEGIN;
SET LOCAL lock_timeout = '3s';
ALTER TABLE booking DROP CONSTRAINT IF EXISTS booking_visit_type_slots_fk;
ALTER TABLE booking ALTER COLUMN visit_type DROP NOT NULL;
-- індекс заповнення (013 його видалив); на малій таблиці звичайне створення коротке
CREATE INDEX IF NOT EXISTS booking_visit_type_missing ON booking (id) WHERE visit_type IS NULL;
DELETE FROM schema_migrations WHERE version = '013';
COMMIT;
