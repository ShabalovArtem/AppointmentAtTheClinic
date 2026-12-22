-- Часові правила картки C02: запис лише на сьогодні або пізніше, штраф 20 % за скасування менш ніж за 2 год
-- до прийому, затримка лікаря (подія doctor.delayed). Правила - у базі, тож однакові для сайту й кол-центру.
--
-- Пацієнт записується на день лікаря, а не на годину, тому «момент прийому» = початок прийому лікаря цього дня
-- (opens_at у зоні клініки) плюс оголошена затримка. Нові колонки мають значення за замовчуванням: версія N пише далі.

SET LOCAL lock_timeout = '3s';

ALTER TABLE doctor_day
  ADD COLUMN opens_at      time    NOT NULL DEFAULT '08:00',  -- початок прийому, місцевий час клініки
  ADD COLUMN delay_min     integer NOT NULL DEFAULT 0 CHECK (delay_min BETWEEN 0 AND 480),
  ADD COLUMN delay_version bigint  NOT NULL DEFAULT 0;        -- entityversion події doctor.delayed

ALTER TABLE booking
  ADD COLUMN cancel_fee_minor bigint NOT NULL DEFAULT 0,      -- нарахований штраф, копійки
  ADD CONSTRAINT booking_cancel_fee CHECK (
    cancel_fee_minor = 0 OR (cancel_fee_minor > 0 AND cancel_reason IS NOT DISTINCT FROM 'patient'));

-- Минулий день - за датою в зоні клініки: о 23:45 за Києвом сьогоднішній день ще чинний.
CREATE FUNCTION doctor_day_is_past(p_day date, p_tz text) RETURNS boolean
LANGUAGE sql STABLE AS $$ SELECT p_day < (now() AT TIME ZONE p_tz)::date $$;

CREATE FUNCTION doctor_day_starts_at(p_day date, p_opens_at time, p_delay_min integer, p_tz text) RETURNS timestamptz
LANGUAGE sql STABLE AS $$ SELECT (p_day + p_opens_at) AT TIME ZONE p_tz + make_interval(mins => p_delay_min) $$;

-- Останній момент безкоштовного скасування: рівно за 2 год - ще без штрафу.
CREATE FUNCTION free_cancel_until(p_starts_at timestamptz) RETURNS timestamptz
LANGUAGE sql STABLE AS $$ SELECT p_starts_at - interval '2 hours' $$;

-- 20 % вартості в цілих копійках, половина копійки - вгору.
CREATE FUNCTION late_cancel_fee(p_price_minor bigint) RETURNS bigint
LANGUAGE sql IMMUTABLE AS $$ SELECT (p_price_minor * 20 + 50) / 100 $$;

CREATE FUNCTION cancel_fee(p_price_minor bigint, p_starts_at timestamptz, p_cancelled_at timestamptz) RETURNS bigint
LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN p_cancelled_at > free_cancel_until(p_starts_at) THEN late_cancel_fee(p_price_minor) ELSE 0 END
$$;

-- take_slots(): як у 005, плюс відмова day-past.
CREATE OR REPLACE FUNCTION take_slots(p_doctor_day_id text, p_slots integer) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  d doctor_day%ROWTYPE;
BEGIN
  SELECT * INTO d FROM doctor_day WHERE id = p_doctor_day_id FOR NO KEY UPDATE;
  IF NOT FOUND THEN
    RETURN 'doctor-day-not-found';
  END IF;
  IF doctor_day_is_past(d.day, d.clinic_tz) THEN
    RETURN 'day-past';
  END IF;
  IF d.closed THEN
    RETURN 'day-closed';
  END IF;
  IF d.slots_taken + p_slots > d.slots_total THEN
    RETURN 'no-free-slots';
  END IF;
  UPDATE doctor_day SET slots_taken = slots_taken + p_slots WHERE id = p_doctor_day_id;
  RETURN NULL;
END
$$;
