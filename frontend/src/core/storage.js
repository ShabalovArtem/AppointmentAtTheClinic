// Обидві частини живуть на одному origin, тож ключі мають префікс частини ("web.", "dpc.").
// Сховище може бути недоступне (приватне вікно) — тоді значення просто не зберігаються.
const wrap = (area) => ({
    get(key) {
        try { return area().getItem(key); } catch { return null; }
    },
    set(key, value) {
        try { value === null ? area().removeItem(key) : area().setItem(key, value); } catch { /* приватне вікно */ }
    },
});

export const local = wrap(() => localStorage);
export const session = wrap(() => sessionStorage);
