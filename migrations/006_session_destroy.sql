-- Web ЛР3 (О3.1): вихід знищує рядок сесії, а не позначає його; прострочені рядки прибираються порціями.
-- Стовпець revoked_at лишається: попередня версія сервера ще пише його під час поетапного оновлення.
DELETE FROM user_session WHERE revoked_at IS NOT NULL;
CREATE INDEX user_session_expires ON user_session (expires_at);
