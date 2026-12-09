-- Web ЛР4: довга операція «перевірка поліса», таблиця вихідних подій, оброблені повідомлення, сповіщення.
--
-- Шлях операції:
--   POST /v1/bookings/{id}/coverage-checks — одна транзакція: operation (pending) + outbox coverage.requested;
--   publisher — читає outbox порціями (FOR UPDATE SKIP LOCKED), надсилає в Kafka, позначає published_at;
--   worker    — викликає страхову з ключем = operation.id, потім ОДНІЄЮ транзакцією: processed_event,
--               стан операції, стан запису (confirmed або cancelled), сповіщення й події результату.

-- Довга операція. Повтор з тим самим Idempotency-Key повертає ту саму операцію (idempotency_key, О2.2).
CREATE TABLE operation (
  id          text PRIMARY KEY,                                   -- op-…; ключ постачальника = id
  user_id     text NOT NULL REFERENCES app_user (id),             -- власник: лише він бачить стан
  kind        text NOT NULL CHECK (kind IN ('coverage-check')),
  booking_id  text NOT NULL REFERENCES booking (id),
  status      text NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
  version     integer NOT NULL DEFAULT 1 CHECK (version > 0),
  result      jsonb,                                              -- підсумок succeeded / причина failed
  error       jsonb,                                              -- тимчасова проблема (карантин, Д4.4)
  attempts    integer NOT NULL DEFAULT 0,                         -- звернень до постачальника
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  CHECK ((status IN ('succeeded', 'failed')) = (result IS NOT NULL))
);
-- На один запис — не більше однієї незавершеної або успішної перевірки: одне резервування покриття на запис.
CREATE UNIQUE INDEX operation_one_live_per_booking ON operation (booking_id) WHERE status <> 'failed';
CREATE INDEX operation_user ON operation (user_id);

-- Transactional Outbox. Конверт CloudEvents 1.0 будується під час запису й більше не змінюється:
-- повторна публікація надсилає ті самі байти з тим самим id.
CREATE TABLE outbox (
  id            uuid PRIMARY KEY,                                 -- = id події (CloudEvents id), UUIDv7
  topic         text NOT NULL CHECK (topic IN ('domain-events', 'notifications')),
  message_key   text NOT NULL,                                    -- ідентифікатор сутності (порядок у розділі)
  envelope      jsonb NOT NULL,
  headers       jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);
-- публікатор читає лише неопубліковані, найстаріші першими
CREATE INDEX outbox_unpublished ON outbox (created_at, id) WHERE published_at IS NULL;

-- Доказ обробки: пара «обробник, подія» в одній транзакції з ефектом.
CREATE TABLE processed_event (
  consumer      text NOT NULL,
  event_id      uuid NOT NULL,
  processed_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Сповіщення користувача (стрічка читається в ЛР5). Позиція зростає в межах користувача; її видає
-- лічильник app_user.notification_seq під блокуванням рядка користувача, тому порядок фіксації
-- сповіщень одного користувача збігається з порядком позицій.
ALTER TABLE app_user ADD COLUMN notification_seq bigint NOT NULL DEFAULT 0;
CREATE TABLE notification (
  user_id     text NOT NULL REFERENCES app_user (id),
  position    bigint NOT NULL CHECK (position > 0),
  id          uuid NOT NULL UNIQUE,
  kind        text NOT NULL,
  payload     jsonb NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, position)
);

-- Запис: результат перевірки поліса й нові причини скасування.
ALTER TABLE booking ADD COLUMN coverage_id text;                  -- effect_id страхової (успішна перевірка)
ALTER TABLE booking DROP CONSTRAINT booking_cancel_reason_check;
ALTER TABLE booking ADD CONSTRAINT booking_cancel_reason_check
  CHECK (cancel_reason IN ('patient', 'day-closed', 'coverage-rejected'));
-- прибирання прострочених утримань (held -> expired) читає лише такі рядки
CREATE INDEX booking_held_expires ON booking (expires_at) WHERE status = 'held';
CREATE INDEX operation_booking ON operation (booking_id);
