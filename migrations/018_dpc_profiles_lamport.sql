-- DPC Д5.1, Д5.2, Д6.2: профілі потокового запиту, сеанси прийому, логічний годинник ресурсу.

-- Профіль запиту. Наявні запити - tumbling (фіксоване вікно).
ALTER TABLE stream_query
  ADD COLUMN profile text NOT NULL DEFAULT 'tumbling',
  ADD COLUMN slide_minutes integer,                     -- sliding: крок вікна
  ADD COLUMN gap_minutes integer,                       -- session: пауза, після якої сеанс завершено
  ALTER COLUMN window_minutes DROP NOT NULL,
  ADD CONSTRAINT stream_query_profile CHECK (
    (profile = 'tumbling' AND window_minutes IS NOT NULL AND slide_minutes IS NULL AND gap_minutes IS NULL)
    OR (profile = 'sliding' AND window_minutes IS NOT NULL AND slide_minutes IS NOT NULL
        AND slide_minutes > 0 AND slide_minutes < window_minutes AND gap_minutes IS NULL)
    OR (profile = 'session' AND window_minutes IS NULL AND slide_minutes IS NULL
        AND gap_minutes IS NOT NULL AND gap_minutes > 0));

-- Фіналізований сеанс: прибуття до лікаря з паузами, меншими за gap_minutes. session_end - останнє прибуття.
CREATE TABLE arrival_session (
  query          text NOT NULL REFERENCES stream_query (name) ON DELETE CASCADE,
  doctor_id      text NOT NULL,
  session_start  timestamptz NOT NULL,
  session_end    timestamptz NOT NULL,
  arrivals       integer NOT NULL CHECK (arrivals > 0),
  late_arrivals  integer NOT NULL CHECK (late_arrivals BETWEEN 0 AND arrivals),
  batch_id       bigint NOT NULL,
  finalized_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (query, doctor_id, session_start),
  CHECK (session_end >= session_start)
);

-- Годинник Лемпорта ресурсу - один на всі ролі. Зберігається в базі: перезапуск api чи друга його копія не
-- повертають час назад. Рядок блокується останнім у транзакції (після ролі, слоту й черги) і тримається до COMMIT,
-- тож порядок lamport збігається з порядком фіксації.
CREATE TABLE coord_clock (
  id     boolean PRIMARY KEY DEFAULT true CHECK (id),  -- рівно один рядок
  value  bigint NOT NULL
);
INSERT INTO coord_clock (value) VALUES (0);

ALTER TABLE coord_history
  ADD COLUMN lamport bigint,       -- час запису на ресурсі; NULL - рядки до цієї міграції
  ADD COLUMN lamport_sent bigint,  -- час відправника в запиті; NULL - клієнт без годинника
  ADD CONSTRAINT coord_history_lamport CHECK (lamport > lamport_sent);
