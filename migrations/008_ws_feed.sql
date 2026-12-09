-- Web ЛР5: квитки підключення WebSocket (О5.1) і межа зберігання стрічки сповіщень (Д5.8).
--
-- Квиток видає app-a/app-b (POST /v1/ws-tickets), погашає шлюз (DELETE … RETURNING — рівно один раз).
-- Квиток прив'язаний до сесії входу: вихід видаляє сесію, а з нею й невикористані квитки (CASCADE);
-- відкриті з'єднання цієї сесії шлюз закриває кодом 1008 за подією session.revoked.
CREATE TABLE ws_ticket (
  ticket_hash   text PRIMARY KEY,                                                -- sha256 квитка
  session_hash  text NOT NULL REFERENCES user_session (token_hash) ON DELETE CASCADE,
  created_at    timestamptz NOT NULL DEFAULT now(),
  expires_at    timestamptz NOT NULL,
  CHECK (expires_at > created_at)
);
CREATE INDEX ws_ticket_session ON ws_ticket (session_hash);
CREATE INDEX ws_ticket_expires ON ws_ticket (expires_at);

-- Д5.8: позиції стрічки до notification_trimmed включно видалено за строком зберігання.
-- Курсор after < notification_trimmed — застарілий (410): частини історії після нього вже немає.
ALTER TABLE app_user ADD COLUMN notification_trimmed bigint NOT NULL DEFAULT 0;
ALTER TABLE app_user ADD CONSTRAINT app_user_notification_trimmed
  CHECK (notification_trimmed BETWEEN 0 AND notification_seq);
CREATE INDEX notification_created ON notification (created_at);
