-- Web Д3.1: список відкликаних JWT. Вихід записує jti токена до кінця його строку; запит із таким jti — 401.
-- Рядки після exp не потрібні (токен і так недійсний): їх видаляє прибирання за expires_at.
CREATE TABLE revoked_jwt (
  jti         text PRIMARY KEY,
  user_id     text NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
  expires_at  timestamptz NOT NULL,
  revoked_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX revoked_jwt_expires ON revoked_jwt (expires_at);

-- Web Д3.2: вхід через OpenID Connect (Keycloak). Особа провайдера — пара (issuer, sub), а не логін:
-- однаковий логін у провайдера не дає доступу до чужого локального облікового запису.
CREATE TABLE oidc_identity (
  issuer      text NOT NULL,
  subject     text NOT NULL,
  user_id     text NOT NULL UNIQUE REFERENCES app_user (id) ON DELETE CASCADE,
  created_at  timestamptz NOT NULL DEFAULT now(),
  last_login  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (issuer, subject)
);
