// Реєстратура: закриття дня лікаря й повідомлення про затримку.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {currentUser} from "./auth.js";
import {dayText, momentText, okHtml, problemHtml} from "./format.js";

export async function loadRegistry() {
    if (currentUser()?.role !== "staff") return;
    try {
        const {data} = await call("GET", "/v1/doctor-days");
        $("registry-days").innerHTML = data.items.map((d) => `<tr>
            <td>${esc(d.doctor?.full_name ?? "")}<br><small class="muted">${esc(d.doctor?.specialty ?? "")} · ${esc(d.id)}</small></td>
            <td>${dayText(d.day)}<br><small class="muted">прийом з ${momentText(d.starts_at, d.clinic_tz)}${d.delay_min ? ` · затримка ${esc(d.delay_min)} хв` : ""}</small></td>
            <td>${d.slots_free.toLocaleString("uk-UA")} / ${d.slots_total.toLocaleString("uk-UA")}</td>
            <td>${d.closed ? `<span class="badge bad">закрито</span>` : d.past ? `<span class="badge rejected">минув</span>` : `<span class="badge ok">відкрито</span>`}</td>
            <td>${d.closed || d.past ? "" : `<button class="btn" data-delay="${esc(d.id)}" data-minutes="${esc(d.delay_min)}">Затримка…</button>
                <button class="btn" data-close="${esc(d.id)}">Закрити день</button>`}</td></tr>`).join("");
        $("registry-days").querySelectorAll("[data-delay]").forEach((b) => (b.onclick = () => delayDay(b.dataset.delay, b.dataset.minutes)));
        $("registry-days").querySelectorAll("[data-close]").forEach((b) => (b.onclick = () => closeDay(b.dataset.close)));
    } catch (error) {
        $("registry-days").innerHTML = `<tr><td colspan="5">${problemHtml(error)}</td></tr>`;
    }
}

async function delayDay(id, current) {
    const answer = prompt("На скільки хвилин від розкладу затримується лікар? 0 — затримку знято", current);
    if (answer === null) return;
    try {
        const {data} = await call("POST", `/v1/doctor-days/${encodeURIComponent(id)}/delay`, {body: {minutes: Number(answer.trim() || NaN)}});
        $("registry-result").innerHTML = okHtml(`<b>200 · Затримка ${esc(data.delay_min)} хв.</b> Сповіщено пацієнтів: ${esc(data.notified_patients)}.`);
    } catch (error) {
        $("registry-result").innerHTML = problemHtml(error);
    }
    loadRegistry();
}

async function closeDay(id) {
    if (!confirm(`Закрити день ${id}? Активні записи буде скасовано.`)) return;
    try {
        const {data} = await call("POST", `/v1/doctor-days/${encodeURIComponent(id)}/close`);
        $("registry-result").innerHTML = okHtml(`<b>200 · День закрито.</b> Скасовано записів: ${data.cancelled_bookings?.length ?? 0}.`);
    } catch (error) {
        $("registry-result").innerHTML = problemHtml(error);
    }
    loadRegistry();
}
