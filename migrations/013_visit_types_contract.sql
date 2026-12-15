-- Web ЛР6, О6.1. Крок 6 «скорочення». Застосовувати лише після того, як:
--   * усі писачі записів (app-a, app-b, api DPC) - нової версії;
--   * `python -m app.backfill visit-types --check` показує 0 рядків без типу;
-- інакше ALTER зупиниться на помилці перевірки й нічого не змінить (файл - одна транзакція).
--
-- Це МЕЖА ПОВЕРНЕННЯ версії N: її INSERT без visit_type далі порушує NOT NULL. Повернути N після цього кроку
-- можна лише разом із migrations/down/013_visit_types_contract.down.sql (послаблює обмеження, даних не змінює).

SET LOCAL lock_timeout = '3s';

-- 1. Перевірка наявних рядків без блокування записів: NOT VALID уже діє для нових, VALIDATE перевіряє старі.
ALTER TABLE booking VALIDATE CONSTRAINT booking_visit_type_fk;

ALTER TABLE booking ADD CONSTRAINT booking_visit_type_not_null CHECK (visit_type IS NOT NULL) NOT VALID;
ALTER TABLE booking VALIDATE CONSTRAINT booking_visit_type_not_null;
-- SET NOT NULL використовує перевірене обмеження й не сканує таблицю вдруге
ALTER TABLE booking ALTER COLUMN visit_type SET NOT NULL;
ALTER TABLE booking DROP CONSTRAINT booking_visit_type_not_null;

-- 2. Тривалість запису відповідає типу: складений ключ на (code, slots) довідника.
ALTER TABLE booking ADD CONSTRAINT booking_visit_type_slots_fk
  FOREIGN KEY (visit_type, slots) REFERENCES visit_type (code, slots) NOT VALID;
ALTER TABLE booking VALIDATE CONSTRAINT booking_visit_type_slots_fk;

-- 3. Допоміжний індекс заповнення більше не потрібен (після NOT NULL він порожній).
DROP INDEX IF EXISTS booking_visit_type_missing;
