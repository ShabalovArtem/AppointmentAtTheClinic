-- Тестовий день дослідів Web ЛР4 (перевірка поліса, керовані відмови, карантин). Кожен дослід реєструє
-- нових пацієнтів, тож інваріант 2 не заважає; не показується в каталозі сайту. Скидання: web/experiments/reset_web.sql.
INSERT INTO doctor_day (id, doctor_id, day, slots_total, price_minor, unprotected_test, experiment) VALUES
  ('web-coverage', 'doc-3', '2026-12-16', 1000, 60000, false, true);
