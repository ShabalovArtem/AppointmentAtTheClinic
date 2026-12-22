// Мої записи: усі сторінки курсора, зміна причини (If-Match), скасування.
import {$, esc} from "../core/dom.js";
import {session} from "../core/storage.js";
import {call} from "./api.js";
import {currentUser} from "./auth.js";
import {checkCoverage} from "./coverage.js";
import {CANCEL_UA, dayText, momentText, money, okHtml, problemHtml, statusBadge, VISIT_UA} from "./format.js";

const bookingsById = new Map();

// Останній переглянутий запис кожного пацієнта цієї вкладки — для демонстрації чужого об'єкта (О3.4).
const SEEN_KEY = "web.seen-bookings";
const seenBookings = () => JSON.parse(session.get(SEEN_KEY) ?? "{}");

export function foreignBookingId() {
    if (!currentUser()) return undefined;
    const other = Object.entries(seenBookings()).find(([owner]) => owner !== currentUser().id);
    return other?.[1];
}

export async function loadAllBookings() {
    if (!currentUser()) return;
    const limit = Number($("page-size").value);
    const rows = [];
    let cursor = null;
    let pages = 0;
    $("pages-info").textContent = "завантаження…";
    try {
        do {
            const query = `?limit=${limit}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
            const {data} = await call("GET", `/v1/bookings${query}`);
            rows.push(...(data.items ?? []));
            cursor = data.next_cursor ?? null;
            pages += 1;
        } while (cursor && pages < 200);
        bookingsById.clear();
        rows.forEach((b) => bookingsById.set(b.id, b));
        if (rows.length) session.set(SEEN_KEY, JSON.stringify({...seenBookings(), [rows[0].patient_id]: rows[0].id}));
        $("pages-info").textContent = `${rows.length} записів, ${pages} стор.`;
        $("bookings").innerHTML = rows.length ? rows.map((b) => {
            const active = b.status === "held" || b.status === "confirmed";
            return `<tr>
            <td class="mono">${esc(b.id)}<br><small class="muted">${b.channel === "call-center" ? "кол-центр" : "сайт"}${b.visit_reason ? ` · ${esc(b.visit_reason)}` : ""}</small></td>
            <td>${esc(b.doctor?.full_name ?? b.doctor_day_id)}<br><small class="muted">${esc(b.doctor?.specialty ?? "")} · ${dayText(b.day)}${b.starts_at ? `<br>прийом з ${momentText(b.starts_at, b.clinic_tz)}` : ""}</small></td>
            <td class="num">${esc(b.slots)}${b.visit_type ? `<br><small class="muted">${esc(VISIT_UA[b.visit_type] ?? b.visit_type)}</small>` : ""}</td><td class="num">${money(b.price)}</td>
            <td>${statusBadge(b.status)}${b.cancel_reason ? `<br><small class="muted">${esc(CANCEL_UA[b.cancel_reason] ?? b.cancel_reason)}${b.cancel_fee?.amount_minor ? `<br>штраф ${money(b.cancel_fee)}` : ""}</small>` : ""}${b.coverage_id ? `<br><small class="muted">поліс: ${esc(b.coverage_id)}</small>` : ""}</td>
            <td>${b.status === "held" ? momentText(b.expires_at, b.clinic_tz) : "—"}</td>
            <td>${b.status === "held" && b.channel === "web" ? `<button class="btn" data-coverage="${esc(b.id)}">Перевірити поліс</button><br>` : ""}${active ? `<button class="btn" data-reason="${esc(b.id)}">Причина</button><br>
                <button class="btn" data-cancel="${esc(b.id)}">Скасувати</button>` : ""}</td></tr>`;
        }).join("") : `<tr class="empty"><td colspan="7">Записів немає</td></tr>`;
        $("bookings").querySelectorAll("[data-reason]").forEach((b) => (b.onclick = () => changeReason(b.dataset.reason)));
        $("bookings").querySelectorAll("[data-coverage]").forEach((b) => (b.onclick = () => {
            b.disabled = true;
            checkCoverage(b.dataset.coverage, $("mine-result"), {onFinal: loadAllBookings});
        }));
        $("bookings").querySelectorAll("[data-cancel]").forEach((b) => (b.onclick = () => cancelBooking(b.dataset.cancel)));
    } catch (error) {
        $("pages-info").textContent = "";
        $("bookings").innerHTML = `<tr><td colspan="7">${problemHtml(error)}</td></tr>`;
    }
}
$("reload").onclick = loadAllBookings;
$("page-size").onchange = loadAllBookings;

async function changeReason(id) {
    const booking = bookingsById.get(id);
    const reason = prompt("Причина візиту", booking?.visit_reason ?? "");
    if (reason === null) return;
    try {
        // If-Match — версія, яку клієнт бачив; якщо хтось змінив запис раніше — 412
        await call("PATCH", `/v1/bookings/${encodeURIComponent(id)}`, {
            body: {visit_reason: reason.trim() || null},
            headers: {"If-Match": `"${booking?.version ?? ""}"`},
        });
        $("mine-result").innerHTML = okHtml("<b>200 · Причину змінено</b>");
    } catch (error) {
        $("mine-result").innerHTML = problemHtml(error);
    }
    loadAllBookings();
}

/** Умови скасування дає сервер; остаточну суму він рахує в момент скасування. Штраф - лише за підтверджений запис. */
function cancelWarning({status, cancel_policy: policy, clinic_tz: tz} = {}) {
    if (status !== "confirmed" || !policy) return "";
    const until = momentText(policy.free_until, tz);
    return Date.now() > Date.parse(policy.free_until)
        ? `\n\nДо прийому менш ніж 2 години: штраф ${money(policy.late_fee)}.`
        : `\n\nБез штрафу — до ${until}, пізніше — ${money(policy.late_fee)}.`;
}

async function cancelBooking(id) {
    if (!confirm(`Скасувати цей запис? Слоти повернуться в розклад.${cancelWarning(bookingsById.get(id))}`)) return;
    try {
        const {data} = await call("POST", `/v1/bookings/${encodeURIComponent(id)}/cancel`);
        const fee = data.cancel_fee?.amount_minor ? ` Штраф за пізнє скасування: ${money(data.cancel_fee)}.` : "";
        $("mine-result").innerHTML = okHtml(`<b>200 · Запис скасовано.</b>${fee}`);
    } catch (error) {
        $("mine-result").innerHTML = problemHtml(error);
    }
    loadAllBookings();
}
