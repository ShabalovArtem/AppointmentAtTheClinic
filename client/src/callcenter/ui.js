import {Problem} from "../core/http.js";
import {API, call} from "./api.js";

export const fmt = (v) => (v === null || v === undefined ? "—" : typeof v === "number" ? v.toLocaleString("uk-UA") : v);

/** Текст помилки для людини: неіснуючий маршрут — це робота, яку ще не зроблено. */
export function explain(error) {
    if (error instanceof Problem) {
        if (error.status === 404 && error.body?.title === "Not Found") {
            return "Маршрут ще не реалізовано (404) — з'явиться у відповідній ЛР.";
        }
        return `${error.status} ${error.body?.title ?? ""}${error.body?.detail ? ` — ${error.body.detail}` : ""}`;
    }
    return `Немає зв'язку з API (${API}): ${error.message}`;
}

export function showJson(pre, value, isProblem = false) {
    pre.classList.toggle("problem", isProblem);
    pre.textContent = typeof value === "string" ? value : JSON.stringify(value, null, 2);
}

export async function into(pre, method, path, body) {
    try {
        const reply = await call(method, path, {body});
        showJson(pre, reply.data);
        return reply;
    } catch (error) {
        showJson(pre, explain(error), true);
        return null;
    }
}
