-- DPC ЛР5: результати потокової задачі (spark/jobs/stream.py) над топіком arrivals.
--
-- stream_query    - запит і його параметри; той самий запит = той самий каталог checkpoint.
-- arrival_window  - ФІНАЛІЗОВАНІ вікна (режим append): один рядок на (запит, лікар, вікно) - О5.2, О5.4.
-- stream_batch    - облік мікропакетів, записаних приймачем: повтор пакета після відновлення видно в replays.
-- stream_progress - прогрес кожного мікропакета (watermark, відкинуті рядки, стан) - свідчення О5.1, О5.3, О5.4.
--
-- Рядок вікна, облік пакета й позначка повтору пишуться в ОДНІЙ транзакції приймача (foreachBatch).

CREATE TABLE stream_query (
  name               text PRIMARY KEY,                  -- STREAM_QUERY; каталог /data/checkpoints/<name>
  topic              text NOT NULL,
  window_minutes     integer NOT NULL CHECK (window_minutes > 0),
  watermark_minutes  integer NOT NULL CHECK (watermark_minutes >= 0),
  dedup              boolean NOT NULL,                  -- О5.1: dropDuplicatesWithinWatermark(event_id)
  sink               text NOT NULL CHECK (sink IN ('idempotent', 'naive')),
  signal_threshold   integer NOT NULL,                  -- сигнал «затримки прийому»: late_arrivals > поріг
  starts             integer NOT NULL DEFAULT 1,        -- запусків процесу з цим checkpoint
  created_at         timestamptz NOT NULL DEFAULT now(),
  started_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE arrival_window (
  query          text NOT NULL REFERENCES stream_query (name) ON DELETE CASCADE,
  doctor_id      text NOT NULL,
  window_start   timestamptz NOT NULL,
  window_end     timestamptz NOT NULL,
  arrivals       integer NOT NULL CHECK (arrivals >= 0),
  late_arrivals  integer NOT NULL CHECK (late_arrivals BETWEEN 0 AND arrivals),  -- прибуття з late_min > 0
  batch_id       bigint NOT NULL,                       -- мікропакет, що фіналізував вікно
  finalized_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (query, doctor_id, window_start),
  CHECK (window_end > window_start)
);

CREATE TABLE stream_batch (
  query         text NOT NULL REFERENCES stream_query (name) ON DELETE CASCADE,
  batch_id      bigint NOT NULL,
  rows          integer NOT NULL,                       -- скільки фіналізованих вікон приніс пакет
  replays       integer NOT NULL DEFAULT 0,             -- повторні доставки того самого пакета (О5.4)
  committed_at  timestamptz NOT NULL DEFAULT now(),
  replayed_at   timestamptz,
  PRIMARY KEY (query, batch_id)
);

CREATE TABLE stream_progress (
  query            text NOT NULL REFERENCES stream_query (name) ON DELETE CASCADE,
  run_id           uuid NOT NULL,                       -- новий після кожного перезапуску процесу
  batch_id         bigint NOT NULL,
  input_rows       bigint NOT NULL,
  watermark        timestamptz,                         -- watermark, з яким виконано пакет
  max_event_time   timestamptz,
  dropped_by_watermark bigint NOT NULL,                 -- сума за операторами стану
  state_rows       jsonb NOT NULL,                      -- {оператор: рядків стану}
  duration_ms      bigint,
  recorded_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (query, run_id, batch_id)
);
CREATE INDEX stream_progress_recorded ON stream_progress (query, recorded_at);
