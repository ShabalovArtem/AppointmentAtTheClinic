import {esc} from "../core/dom.js";
import {Problem} from "../core/http.js";
import {API} from "./api.js";

/** Гроші — цілі копійки; форматуємо без дробових обчислень. */
export function money(price) {
    if (!price || !Number.isInteger(price.amount_minor)) return "—";
    const {amount_minor: m, currency} = price;
    const whole = Math.trunc(m / 100).toLocaleString("uk-UA");
    const cents = String(Math.abs(m % 100)).padStart(2, "0");
    return `${whole},${cents} ${currency === "UAH" ? "грн" : esc(currency)}`;
}

/** Календарна дата прийому (date) — без перетворення зон. */
export function dayText(iso) {
    const [y, m, d] = String(iso).split("-").map(Number);
    if (!y) return esc(iso);
    return new Date(Date.UTC(y, m - 1, d)).toLocaleDateString("uk-UA", {timeZone: "UTC", weekday: "short", day: "numeric", month: "long"});
}

/** Момент (timestamptz) — показуємо в зоні клініки. */
export function momentText(iso, tz) {
    if (!iso) return "—";
    try {
        return new Date(iso).toLocaleString("uk-UA", {timeZone: tz || "Europe/Kyiv", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit"});
    } catch {
        return esc(iso);
    }
}

export function problemHtml(error) {
    if (!(error instanceof Problem)) return `<div class="problem-box">Немає зв'язку з ${esc(API)}: ${esc(error.message)}</div>`;
    const p = error.body ?? {};
    const errors = Array.isArray(p.errors) ? `<ul>${p.errors.map((e) => `<li><code>${esc(e.field)}</code>: ${esc(e.message)}</li>`).join("")}</ul>` : "";
    return `<div class="problem-box"><b>${esc(p.status ?? error.status)} · ${esc(p.title ?? "Помилка")}</b>
        ${p.detail ? `<br>${esc(p.detail)}` : ""}${errors}<br><code>${esc(p.type ?? "")}</code></div>`;
}
export const okHtml = (html) => `<div class="ok-box">${html}</div>`;

const STATUS_UA = {held: "утримано", confirmed: "підтверджено", expired: "строк сплив", cancelled: "скасовано", visited: "відвідано", no_show: "неявка"};
export const CANCEL_UA = {patient: "пацієнтом", "day-closed": "день закрито реєстратурою", "coverage-rejected": "страхова відмовила в покритті"};
export const statusBadge = (s) => `<span class="badge ${s === "held" ? "processing" : s === "confirmed" || s === "visited" ? "done" : "rejected"}">${esc(STATUS_UA[s] ?? s)}</span>`;

/** ЛР6: типи прийому (сервер N поля visit_type не має - нічого не показуємо). */
export const VISIT_UA = {consultation: "консультація", examination: "огляд"};
