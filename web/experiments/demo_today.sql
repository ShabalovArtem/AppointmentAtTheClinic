-- Показ часових правил на сайті: сьогоднішній день педіатра, прийом починається за годину від запуску
-- (скасування підтвердженого запису - зі штрафом 20 %) і вчорашній день (запис відхиляється, у каталозі його немає).
--   docker compose exec -T postgres psql -U app -d app < web/experiments/demo_today.sql
-- Повторний запуск того самого дня лише переносить початок прийому.
INSERT INTO doctor_day (id, doctor_id, day, opens_at, slots_total, price_minor)
SELECT 'dd-demo-' || to_char(t.at, 'YYYYMMDD'), 'doc-3', t.at::date, date_trunc('minute', t.at)::time, 20, 60000
FROM (SELECT now() AT TIME ZONE 'Europe/Kyiv' + interval '1 hour' AS at) t
UNION ALL
SELECT 'dd-demo-past', 'doc-4', (now() AT TIME ZONE 'Europe/Kyiv')::date - 1, '08:00', 20, 70000
ON CONFLICT (id) DO UPDATE SET day = EXCLUDED.day, opens_at = EXCLUDED.opens_at, delay_min = 0
RETURNING id, day, opens_at;
