// О4.5: перевірка поліса — довга операція. Запуск (202 + Location), далі опитування стану.
// Пауза між запитами не менша за Retry-After, зростає з розсіюванням; загальний час обмежено:
// після нього — «операція ще виконується», а не нескінченний індикатор.
import {esc} from "../core/dom.js";
import {newKey, Problem} from "../core/http.js";
import {call, callWithRetry, UnknownOutcome} from "./api.js";
import {okHtml, problemHtml} from "./format.js";

export const POLL = {baseMs: 1_000, capMs: 8_000, budgetMs: 90_000};

const REASON_UA = {
    "policy-rejected": "страхова відмовила",
    "hold-expired": "строк утримання сплив до підтвердження",
    "booking-cancelled": "запис уже скасовано",
};
const STATUS_UA = {pending: "у черзі", running: "страхова перевіряє", succeeded: "покриття підтверджено", failed: "відмова"};

/** Опитує операцію до кінцевого стану або до кінця бюджету часу. */
export async function pollOperation(location, {onUpdate, policy = POLL} = {}) {
    const started = Date.now();
    for (let n = 1; ; n += 1) {
        const {data, headers} = await call("GET", location);
        onUpdate?.(data, n);
        if (data.status === "succeeded" || data.status === "failed") return data;
        const retryAfterMs = (Number(headers.get("retry-after")) || 1) * 1000;
        const grow = Math.min(policy.capMs, policy.baseMs * 2 ** (n - 1));
        const delay = Math.max(retryAfterMs, grow / 2 + Math.random() * grow / 2);
        if (Date.now() - started + delay > policy.budgetMs) return {...data, timedOut: true};
        await new Promise((resolve) => setTimeout(resolve, delay));
    }
}

/** Опис стану операції для користувача. */
export function operationHtml(op, polls) {
    const head = `<b>Операція ${esc(op.id)}</b> · ${esc(STATUS_UA[op.status] ?? op.status)} · версія ${esc(op.version)}`
        + (polls ? ` · запитів стану: ${polls}` : "");
    if (op.timedOut) {
        return `<div class="problem-box">${head}<br>Операція ще виконується — перевірте стан пізніше
            <button class="btn" data-op="${esc(op.id)}">Перевірити стан</button></div>`;
    }
    if (op.status === "succeeded") {
        return okHtml(`${head}<br>Запис підтверджено, резервування покриття <code>${esc(op.result?.coverage_id ?? "")}</code>`);
    }
    if (op.status === "failed") {
        const r = op.result ?? {};
        return `<div class="problem-box">${head}<br>Причина: ${esc(REASON_UA[r.reason] ?? r.reason)}${r.detail ? ` — ${esc(r.detail)}` : ""}`
            + `${r.booking_status ? `<br>Стан запису: ${esc(r.booking_status)}` : ""}</div>`;
    }
    const note = op.error?.code === "quarantined" ? "<br><small>страхова недоступна; перевірку буде повторено</small>" : "";
    return `<div class="ok-box">${head} …${note}</div>`;
}

/** Запуск перевірки поліса для запису й показ результату в target. */
export async function checkCoverage(bookingId, target, {onFinal} = {}) {
    const show = (op, polls) => { target.innerHTML = operationHtml(op, polls); bindResume(target, onFinal); };
    target.innerHTML = okHtml(`Запуск перевірки поліса для ${esc(bookingId)}…`);
    let location;
    try {
        // той самий ключ у всіх повторах запуску (О2.4): друга операція не створиться
        const {data, headers} = await callWithRetry("POST", `/v1/bookings/${encodeURIComponent(bookingId)}/coverage-checks`,
            {body: {}, idempotencyKey: newKey()});
        location = headers.get("location") ?? `/v1/operations/${data.id}`;
        show(data, 0);
    } catch (error) {
        // перевірку цього запису вже запущено раніше — стежимо за нею
        if (error instanceof Problem && error.status === 409 && error.body?.operation_url) {
            location = error.body.operation_url;
        } else {
            target.innerHTML = error instanceof UnknownOutcome
                ? `<div class="problem-box">Результат запуску невідомий: ${error.attempts} спроб без відповіді. Оновіть записи.</div>`
                : problemHtml(error);
            return;
        }
    }
    await follow(location, target, show, onFinal);
}

async function follow(location, target, show, onFinal) {
    try {
        const op = await pollOperation(location, {onUpdate: show});
        show(op);
        if (!op.timedOut) onFinal?.(op);
    } catch (error) {
        target.innerHTML = problemHtml(error);
    }
}

function bindResume(target, onFinal) {
    target.querySelectorAll("[data-op]").forEach((b) => (b.onclick = () => follow(
        `/v1/operations/${encodeURIComponent(b.dataset.op)}`, target,
        (op, polls) => { target.innerHTML = operationHtml(op, polls); bindResume(target, onFinal); }, onFinal)));
}
