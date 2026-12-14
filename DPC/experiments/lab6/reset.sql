-- Скидання тестових даних ЛР6: черга й звільнені слоти днів wl-fenced і wl-unprotected, історія й покоління
-- ролі досліду без захисту. Історія основної ролі assigner не видаляється: покоління в ній лише зростають.
BEGIN;
DELETE FROM freed_slot WHERE doctor_day_id IN ('wl-fenced', 'wl-unprotected');
DELETE FROM waitlist_entry WHERE doctor_day_id IN ('wl-fenced', 'wl-unprotected');
DELETE FROM coord_history WHERE role = 'assigner-unsafe';
DELETE FROM coord_role WHERE role = 'assigner-unsafe';
COMMIT;
