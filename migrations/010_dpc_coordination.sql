-- DPC ЛР6: роль «розподільник скасованих слотів» і захист ресурсу перевіркою покоління (fencing).
--
-- waitlist_entry - черга очікування пацієнтів до дня лікаря (терміновий пріоритет 0 іде першим).
-- freed_slot     - звільнений слот (скасування або сплив утримання); offered_to - кому його запропоновано.
--                  Захищений запис ролі - саме ця пропозиція: її робить лише власник ролі з поточним поколінням.
-- coord_role     - зареєстроване покоління ролі (create_revision ключа ролі в etcd). Рядок ролі - точка
--                  серіалізації: реєстрація бере його FOR UPDATE, запис - FOR SHARE, тож запис зі старим
--                  поколінням не може зафіксуватися після реєстрації нового.
-- coord_history  - історія операцій ролі з результатом перевірки: і прийняті, і відхилені (О6.3).
--
-- Ресурс навмисно довіряє рішенню чинного власника (один записувач) і не перевіряє, чи слот уже
-- запропоновано: від застарілого власника захищає лише перевірка покоління. Без неї (FENCING=off, лише дні
-- unprotected_test) той самий слот отримують двоє пацієнтів - це й показує дослід О6.3.

CREATE TABLE waitlist_entry (
  id             text PRIMARY KEY,
  doctor_day_id  text NOT NULL REFERENCES doctor_day (id),
  patient_id     text NOT NULL,
  priority       smallint NOT NULL DEFAULT 1 CHECK (priority IN (0, 1)),  -- 0 - терміново
  state          text NOT NULL DEFAULT 'waiting' CHECK (state IN ('waiting', 'offered')),
  created_at     timestamptz NOT NULL DEFAULT now(),
  offered_at     timestamptz,
  CHECK ((state = 'offered') = (offered_at IS NOT NULL))
);
-- пацієнт стоїть у черзі до дня лікаря не більше одного разу
CREATE UNIQUE INDEX waitlist_one_waiting ON waitlist_entry (patient_id, doctor_day_id) WHERE state = 'waiting';
-- порядок обслуговування черги: пріоритет, потім час постановки
CREATE INDEX waitlist_queue ON waitlist_entry (doctor_day_id, priority, created_at) WHERE state = 'waiting';

CREATE TABLE freed_slot (
  id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  doctor_day_id       text NOT NULL REFERENCES doctor_day (id),
  booking_id          text,          -- без FK: скидання даних Web видаляє бронювання, історія слоту лишається
  freed_at            timestamptz NOT NULL DEFAULT now(),
  offered_to          text REFERENCES waitlist_entry (id),
  offered_generation  bigint,
  offered_at          timestamptz,
  CHECK ((offered_to IS NULL) = (offered_at IS NULL))
);
CREATE INDEX freed_slot_open ON freed_slot (doctor_day_id, freed_at) WHERE offered_to IS NULL;
CREATE INDEX freed_slot_offered_to ON freed_slot (offered_to);

-- Скасування чи сплив запису, що займав слоти, звільняє їх: по рядку freed_slot на кожен слот.
CREATE FUNCTION booking_frees_slots() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO freed_slot (doctor_day_id, booking_id)
  SELECT NEW.doctor_day_id, NEW.id FROM generate_series(1, NEW.slots);
  RETURN NULL;
END
$$;

CREATE TRIGGER booking_frees_slots AFTER UPDATE OF status ON booking
  FOR EACH ROW
  WHEN (NEW.status IN ('cancelled', 'expired') AND OLD.status IN ('held', 'confirmed'))
  EXECUTE FUNCTION booking_frees_slots();

CREATE TABLE coord_role (
  role           text PRIMARY KEY,
  generation     bigint NOT NULL CHECK (generation > 0),
  owner          text NOT NULL,
  registered_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE coord_history (
  seq                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- порядок під блокуванням рядка ролі
  role                text NOT NULL,
  kind                text NOT NULL CHECK (kind IN ('establish', 'assign')),
  owner               text NOT NULL,
  generation          bigint NOT NULL,    -- покоління, з яким прийшов запит
  current_generation  bigint,             -- зареєстроване покоління в момент перевірки (NULL - жодного)
  operation_id        text,
  slot_id             bigint,
  waitlist_id         text,
  result              text NOT NULL CHECK (result IN ('OK', 'STALE', 'UNREGISTERED', 'REPLAY', 'CONFLICT')),
  fenced              boolean NOT NULL,   -- false - перевірку покоління вимкнено (FENCING=off, день unprotected_test)
  at                  timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (kind = 'establish' OR (operation_id IS NOT NULL AND slot_id IS NOT NULL AND waitlist_id IS NOT NULL))
);
CREATE INDEX coord_history_role ON coord_history (role, seq);
-- дедуплікація операцій: один прийнятий запис на (роль, покоління, operation_id); повтор - REPLAY
CREATE UNIQUE INDEX coord_history_operation ON coord_history (role, generation, operation_id)
  WHERE kind = 'assign' AND result = 'OK';
