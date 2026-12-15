-- Web ЛР6, О6.1. Крок 1 «розширення»: типи прийому різної тривалості (картка C02, розд. 6).
-- Консультація займає 1 слот, огляд - 2; запит без типу - консультація.
--
-- Нічого, потрібного версії N, не змінюється: нова колонка необов'язкова й без значення за замовчуванням
-- (зміна лише опису таблиці, без переписування рядків), N її не знає й далі пише рядки без неї.
-- Зовнішній ключ - NOT VALID: наявні рядки не перевіряються (довгого блокування немає), нові - так.
-- Обов'язковість і відповідність «тип - кількість слотів» додає лише крок скорочення 013.

SET LOCAL lock_timeout = '3s';  -- не стояти в черзі блокувань перед записами довше, ніж треба

CREATE TABLE visit_type (
  code   text PRIMARY KEY,
  slots  integer NOT NULL CHECK (slots BETWEEN 1 AND 2),
  title  text NOT NULL,
  UNIQUE (code, slots)  -- для складеного ключа booking (visit_type, slots) у кроці 013
);

INSERT INTO visit_type (code, slots, title) VALUES
  ('consultation', 1, 'Консультація'),
  ('examination',  2, 'Огляд');

ALTER TABLE booking ADD COLUMN visit_type text;
ALTER TABLE booking ADD CONSTRAINT booking_visit_type_fk
  FOREIGN KEY (visit_type) REFERENCES visit_type (code) NOT VALID;

-- Прапорці функцій: нову поведінку вмикає оператор командою `python -m app.flags enable visit-types`
-- після перевірки даних і версій писачів (web/server/app/flags.py).
CREATE TABLE feature_flag (
  name        text PRIMARY KEY,
  enabled     boolean NOT NULL DEFAULT false,
  changed_at  timestamptz NOT NULL DEFAULT now(),
  changed_by  text,
  note        text
);

INSERT INTO feature_flag (name, enabled, note) VALUES
  ('visit-types', false, 'О6.1: типи прийому в API і клієнті');
