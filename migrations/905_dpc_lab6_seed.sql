-- Тестові дні дослідів DPC ЛР6 (черга очікування і розподільник скасованих слотів), поза каталогом сайту.
--   wl-fenced       - дослід О6.3 із перевіркою покоління;
--   wl-unprotected  - той самий дослід без неї (FENCING=off діє лише на днях unprotected_test).
-- Скидання: DPC/experiments/lab6/reset.sql.
INSERT INTO doctor_day (id, doctor_id, day, slots_total, price_minor, unprotected_test, experiment) VALUES
  ('wl-fenced',      'doc-2', '2026-12-17', 16, 90000, false, true),
  ('wl-unprotected', 'doc-2', '2026-12-18', 16, 90000, true,  true);
