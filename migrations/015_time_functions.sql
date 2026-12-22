-- Web ЛР1, Д1.1 і Д1.5: правило «день минув» як чиста функція, що отримує поточний час параметром. Тоді межу доби
-- й переведення годинника перевіряє один SELECT, без очікування й зміни годинника сервера. Так само вже влаштовано
-- cancel_fee(ціна, прийом, момент скасування) з 014.

-- Доба клініки як інтервал [початок, кінець): 23:45 належить своєму дню, 00:00 - наступному.
-- У дні переведення годинника вона триває 23 або 25 годин.
CREATE FUNCTION doctor_day_range(p_day date, p_tz text) RETURNS tstzrange
LANGUAGE sql IMMUTABLE AS $$
  SELECT tstzrange(p_day::timestamp AT TIME ZONE p_tz, (p_day + 1)::timestamp AT TIME ZONE p_tz, '[)')
$$;

CREATE FUNCTION doctor_day_is_past(p_day date, p_tz text, p_now timestamptz) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$ SELECT p_now >= upper(doctor_day_range(p_day, p_tz)) $$;

-- Старий виклик лишається для маршрутів і кол-центру: те саме правило з поточним часом.
CREATE OR REPLACE FUNCTION doctor_day_is_past(p_day date, p_tz text) RETURNS boolean
LANGUAGE sql STABLE AS $$ SELECT doctor_day_is_past(p_day, p_tz, now()) $$;
