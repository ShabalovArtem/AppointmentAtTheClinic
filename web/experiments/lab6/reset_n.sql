-- Скидання СТЕНДУ досліду О6.1 до схеми версії N (до міграції 011). Це не відкат випуску: колонка visit_type
-- видаляється разом зі значеннями, тож справжній випуск так не повертають (див. README, «межа повернення»).
-- Писачі записів (app-a, app-b, api) мають уже працювати на образах v1. Виконує upgrade_check.py --from-n.
BEGIN;
SET LOCAL lock_timeout = '3s';
DROP INDEX IF EXISTS booking_visit_type_missing;
ALTER TABLE booking DROP COLUMN IF EXISTS visit_type;
DROP TABLE IF EXISTS visit_type;
DROP TABLE IF EXISTS feature_flag;
DELETE FROM schema_migrations WHERE version >= '011' AND version < '900';
COMMIT;
