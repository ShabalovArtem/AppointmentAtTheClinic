-- DPC Д3.3: ключ ідемпотентності POST /v1/booking-requests (заголовок Idempotency-Key).
-- Ключ записується в ТІЙ САМІЙ транзакції, що й рядок booking_request: або обидва, або нічого.
-- Повтор із тим самим ключем і тілом повертає той самий request_id; з іншим тілом (інший відбиток) — 409.
-- Одночасні дублікати чекають на унікальному ключі, тож приймається рівно один запит.
CREATE TABLE dpc_idempotency (
  key         text PRIMARY KEY,
  fingerprint text NOT NULL,                                 -- SHA-256 канонічного JSON тіла
  -- ключ вставляється ПЕРШИМ (на ньому чекають дублікати), рядок запиту — далі в тій самій транзакції
  request_id  text NOT NULL REFERENCES booking_request (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
  created_at  timestamptz NOT NULL DEFAULT now(),
  CHECK (length(key) BETWEEN 1 AND 128)
);
