// Каталог лікарів і головна операція — запис.
import {$, esc} from "../core/dom.js";
import {newKey} from "../core/http.js";
import {call, callWithRetry, UnknownOutcome} from "./api.js";
import {currentUser} from "./auth.js";
import {dayText, momentText, money, okHtml, problemHtml, statusBadge, VISIT_UA} from "./format.js";

let currentDoctor = null;

/** ЛР6: типи прийому. Сервер N відповідає 404, сервер N+1 з вимкненим прапорцем - enabled: false: тоді клієнт
 *  лишається на виборі кількості слотів (тіло {slots}, як у клієнта N). */
export async function visitTypes() {
    try {
        const {data} = await call("GET", "/v1/visit-types");
        return data.enabled ? data.items : null;
    } catch {
        return null;
    }
}

const SLOT_CHOICES = [{label: "1 слот", slots: 1, body: {slots: 1}}, {label: "2 слоти", slots: 2, body: {slots: 2}}];
const typeChoices = (types) => types.map((t) => ({
    label: `${t.title} · ${t.slots} сл.`, slots: t.slots, body: {visit_type: t.code},
}));

export async function loadDoctors() {
    try {
        const {data} = await call("GET", "/v1/doctors");
        $("doctors").innerHTML = data.items.map((d) => `<button class="doctor" data-id="${esc(d.id)}" aria-pressed="false">
            <b>${esc(d.full_name)}</b><small>${esc(d.specialty)}</small></button>`).join("");
        for (const button of $("doctors").querySelectorAll(".doctor")) {
            button.onclick = () => {
                $("doctors").querySelectorAll(".doctor").forEach((b) => b.setAttribute("aria-pressed", String(b === button)));
                currentDoctor = button.dataset.id;
                loadDays();
            };
        }
    } catch (error) {
        $("doctors").innerHTML = problemHtml(error);
    }
}

async function loadDays() {
    if (!currentDoctor) return;
    try {
        const [{data}, types] = await Promise.all([
            call("GET", `/v1/doctors/${encodeURIComponent(currentDoctor)}/days`), visitTypes()]);
        const choices = types ? typeChoices(types) : SLOT_CHOICES;
        $("days-title").textContent = `Дні прийому · ${data.doctor?.full_name ?? ""}`;
        $("days").innerHTML = data.items.length ? data.items.map((d) => {
            const share = d.slots_total ? (100 * (d.slots_total - d.slots_free)) / d.slots_total : 0;
            return `<tr>
                <td>${dayText(d.day)}<br><small class="muted">${esc(d.clinic_tz)} · слот ${esc(d.slot_minutes ?? 15)} хв</small></td>
                <td><div class="bar ${d.slots_free < 1 ? "full" : ""}" style="height:18px"><div style="width:${share}%"></div>
                    <span>${d.slots_free.toLocaleString("uk-UA")} / ${d.slots_total.toLocaleString("uk-UA")}</span></div></td>
                <td class="num">${money(d.price)}</td>
                <td>${choices.map((c, i) => `<button class="btn ${i ? "" : "primary"}" data-day="${esc(d.id)}" data-choice="${i}"
                    ${d.slots_free < c.slots ? "disabled" : ""}>${esc(c.label)}</button>`).join(" ")}</td></tr>`;
        }).join("") : `<tr class="empty"><td colspan="4">Немає відкритих днів</td></tr>`;
        for (const button of $("days").querySelectorAll("button[data-day]")) {
            button.onclick = () => book(button.dataset.day, choices[Number(button.dataset.choice)].body);
        }
    } catch (error) {
        $("days").innerHTML = `<tr><td colspan="4">${problemHtml(error)}</td></tr>`;
    }
}

/** Нова дія користувача — новий ключ; «Перевірити ще раз» після невідомого результату — той самий ключ і тіло. */
async function book(doctorDayId, choice, retryOf = null) {
    if (!currentUser()) {
        $("book-result").innerHTML = `<div class="problem-box">Щоб записатися, увійдіть або зареєструйтеся (картка «Вхід» угорі).</div>`;
        return;
    }
    const reason = $("reason").value.trim();
    const body = retryOf?.body ?? {doctor_day_id: doctorDayId, ...choice, ...(reason ? {visit_reason: reason} : {})};
    const key = retryOf?.key ?? newKey();
    const attemptsLog = [];
    $("book-result").innerHTML = `<p class="hint">Записуємо… (Idempotency-Key <code>${esc(key.slice(0, 8))}…</code>)</p>`;
    try {
        const {data, headers, attempts} = await callWithRetry("POST", "/v1/bookings", {
            body, idempotencyKey: key,
            onRetry: ({attempt, delay, status}) => {
                attemptsLog.push(`спроба ${attempt}: ${status ? `HTTP ${status}` : "немає відповіді"}, повтор через ${(delay / 1000).toFixed(1)} с`);
                $("book-result").innerHTML = `<p class="hint">${attemptsLog.map(esc).join("<br>")}<br>Повторюємо з тим самим ключем…</p>`;
            },
        });
        const replayed = headers.get("idempotent-replayed") === "true";
        $("book-result").innerHTML = okHtml(`<b>201 · Запис створено</b> — ${statusBadge(data.status)}
            ${esc(data.doctor?.full_name ?? "")}, ${dayText(data.day)}, ${data.visit_type ? `${esc(VISIT_UA[data.visit_type] ?? data.visit_type)}, ` : ""}${data.slots} сл., ${money(data.price)}.
            Підтвердити до ${momentText(data.expires_at, data.clinic_tz)}.<br><code>${esc(headers.get("location") ?? "")}</code>
            ${attempts > 1 || replayed ? `<br><small>Спроба ${attempts}${replayed ? "; сервер повернув збережений результат — запис створено один раз" : ""}.
            ${attemptsLog.map(esc).join("; ")}</small>` : ""}`);
        loadDays();
    } catch (error) {
        if (error instanceof UnknownOutcome) {
            $("book-result").innerHTML = `<div class="problem-box"><b>Результат невідомий.</b> Після ${error.attempts} спроб
                відповіді немає — запис міг створитися або ні. Повторна перевірка з тим самим ключем не створить другого запису.
                <br><small>${attemptsLog.map(esc).join("<br>")}</small>
                <br><button class="btn" id="retry-same-key">Перевірити ще раз (той самий ключ)</button></div>`;
            $("retry-same-key").onclick = () => book(body.doctor_day_id, null, {key, body});
            return;
        }
        $("book-result").innerHTML = problemHtml(error);
        if (error.status === 409 || error.status === 404) loadDays();
    }
}
