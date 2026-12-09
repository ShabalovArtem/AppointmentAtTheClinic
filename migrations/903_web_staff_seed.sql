-- Тестовий день для функції персоналу (Web О3.2): приклад id у POST /v1/doctor-days/{id}/close (web/openapi.yaml).
-- Засіб перевірки закриває саме його, а не робочі дні; повторне закриття повертає той самий стан.
-- Не показується в каталозі сайту (experiment); web/experiments/reset_web.sql знову відкриває його.
INSERT INTO doctor_day (id, doctor_id, day, slots_total, price_minor, unprotected_test, experiment) VALUES
  ('web-staff', 'doc-2', '2026-12-15', 10, 90000, false, true);
