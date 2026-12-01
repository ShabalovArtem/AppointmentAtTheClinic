// ЛР1: запис, черга, ресурс, метрики.
import {$, esc} from "../core/dom.js";
import {Problem} from "../core/http.js";
import {API, call, FINAL} from "./api.js";
import {explain, fmt} from "./ui.js";

const shortId = () => crypto.randomUUID().slice(0, 8);

const requests = new Map(); // request_id -> останній відомий стан
const MAX_ROWS = 300;

function log(text, kind = "") {
    const line = document.createElement("div");
    line.className = kind;
    line.textContent = `${new Date().toLocaleTimeString("uk-UA")}  ${text}`;
    $("l1-log").prepend(line);
    while ($("l1-log").childElementCount > 60) $("l1-log").lastElementChild.remove();
}

export async function loadDays() {
    try {
        const {data} = await call("GET", "/v1/doctor-days");
        for (const select of [$("l1-day"), $("l3-day")]) {
            const keep = select.value;
            select.innerHTML = data.items
                .map((d) => `<option value="${esc(d.id)}">${esc(d.id)} · ${esc(d.full_name)}, ${esc(d.specialty)} · ${esc(d.day)}</option>`)
                .join("");
            select.value = keep || (data.items.some((d) => d.id === "dd-small") ? "dd-small" : data.items[0]?.id);
        }
    } catch (error) {
        log(explain(error), "bad");
    }
}

function badge(state) {
    return `<span class="badge ${esc(state)}">${esc(state)}</span>`;
}

function renderRequests() {
    const rows = [...requests.values()].slice(-MAX_ROWS).reverse();
    $("l1-requests").innerHTML = rows.length
        ? rows.map((r) => `<tr title="${esc(r.reason ?? "")}">
            <td class="mono">${esc(r.id)}<br><small>${esc(r.doctor_day_id)} · ${esc(r.patient_id)}</small></td>
            <td>${badge(r.state)}${r.reason ? `<br><small>${esc(r.reason)}</small>` : ""}</td>
            <td class="num">${fmt(r.timing?.queue_wait_ms)}</td>
            <td class="num">${fmt(r.timing?.processing_ms)}</td>
            <td class="num">${fmt(r.timing?.total_ms)}</td></tr>`).join("")
        : `<tr class="empty"><td colspan="5">Ще немає запитів</td></tr>`;
}

/** Подати один запит. Повертає HTTP-статус (0 — немає зв'язку). */
async function submit(body, {quiet = false} = {}) {
    try {
        const reply = await call("POST", "/v1/booking-requests", {body});
        requests.set(body.request_id, {id: body.request_id, ...body, state: reply.data.state});
        if (!quiet) log(`202 ${body.request_id} → у черзі`, "ok");
        return reply.status;
    } catch (error) {
        if (!quiet) log(`${body.request_id}: ${explain(error)}`, "bad");
        return error instanceof Problem ? error.status : 0;
    }
}

export async function pollPending() {
    const pending = [...requests.values()].filter((r) => !FINAL.has(r.state)).slice(0, 40);
    await Promise.all(pending.map(async (r) => {
        try {
            const {data} = await call("GET", `/v1/booking-requests/${encodeURIComponent(r.id)}`);
            requests.set(r.id, {...data, quietFinal: r.quietFinal});
            if (FINAL.has(data.state) && !r.quietFinal) {
                log(`${data.id}: ${data.state}${data.reason ? ` (${data.reason})` : ""}`, data.state === "done" ? "ok" : "bad");
            }
        } catch { /* наступна спроба */ }
    }));
    if (pending.length) {
        renderRequests();
        refreshResource();
    }
}

$("l1-book").onclick = () => {
    const patient = $("l1-patient").value.trim() || "p-1";
    submit({
        request_id: `req-${shortId()}`,
        doctor_day_id: $("l1-day").value,
        patient_id: $("l1-invalid").checked ? `invalid-${patient}` : patient,
        slots: Number($("l1-slots").value) || 1,
    }).then(renderRequests);
};

async function series(dayId, count, label) {
    const statuses = await Promise.all(Array.from({length: count}, (_, i) =>
        submit({request_id: `${label}-${shortId()}`, doctor_day_id: dayId, patient_id: `p-${i}`, slots: 1}, {quiet: true})));
    const counts = statuses.reduce((acc, s) => ({...acc, [s]: (acc[s] ?? 0) + 1}), {});
    for (const r of requests.values()) if (r.id.startsWith(label)) r.quietFinal = true;
    log(`${label}: ${count} запитів → ${Object.entries(counts).map(([k, v]) => `${k}×${v}`).join(", ")}`, counts[429] ? "bad" : "ok");
    renderRequests();
}

$("l1-burst").onclick = async (event) => {
    event.target.disabled = true;
    await series($("l1-day").value, Math.min(500, Number($("l1-burst-n").value) || 80), "burst");
    event.target.disabled = false;
};

$("l1-race").onclick = async (event) => {
    const day = $("l1-race-day").value;
    event.target.disabled = true;
    $("l1-day").value = day;
    await refreshResource();
    await series(day, 40, "race");
    event.target.disabled = false;
};

$("l1-day").onchange = () => refreshResource();

export async function refreshResource() {
    const id = $("l1-day").value;
    if (!id) return;
    try {
        const {data: d} = await call("GET", `/v1/doctor-day/${encodeURIComponent(id)}`);
        const share = Math.min(100, (100 * d.booked) / d.slots_total);
        const over = d.booked > d.slots_total;
        $("l1-res-title").textContent = d.id;
        $("l1-res").innerHTML = `
            <p class="hint" style="margin:0 0 10px">${esc(d.specialty)} · ${esc(d.day)}</p>
            <div class="bar ${over ? "over" : share >= 100 ? "full" : ""}"><div style="width:${share}%"></div>
                <span>${fmt(d.booked)} / ${fmt(d.slots_total)} слотів</span></div>
            <div class="stats" style="margin-top:10px">
                <div class="stat"><b>${fmt(d.slots_taken)}</b><small>slots_taken</small></div>
                <div class="stat"><b>${fmt(d.booked)}</b><small>фактично записано</small></div>
                <div class="stat"><b>${fmt(d.slots_free)}</b><small>вільно</small></div>
            </div>
            <p style="margin:12px 0 0">Інваріант: ${d.invariant_ok
                ? `<span class="badge ok">виконано</span>`
                : `<span class="badge bad">порушено</span> <small>${d.slots_taken !== d.booked ? "втрачені оновлення" : ""}${over ? " · записано понад наявні слоти" : ""}</small>`}</p>`;
    } catch (error) {
        $("l1-res").innerHTML = `<p class="hint">${esc(explain(error))}</p>`;
    }
}

const INTERVALS = [
    ["queue_wait_ms", "очікування в черзі"],
    ["processing_ms", "оброблення"],
    ["total_ms", "повне виконання"],
    ["delivery_wait_ms", "очікування видачі"],
];

export async function refreshMetrics() {
    try {
        const reply = await fetch(API + "/metrics");
        const m = await reply.json();
        const cap = m.queue_capacity ?? 50;
        const len = m.queue_length ?? 0;
        const bar = $("l1-qbar");
        bar.classList.toggle("full", len >= cap);
        bar.firstElementChild.style.width = `${(100 * len) / cap}%`;
        bar.lastElementChild.textContent = len >= cap ? "черга повна" : "";
        $("l1-qtext").textContent = `${len} / ${cap}`;
        document.querySelectorAll(".cap").forEach((el) => (el.textContent = cap));

        const workers = m.workers ?? 0;
        $("l1-wcount").textContent = workers;
        $("l1-workers").innerHTML = Array.from({length: workers}, (_, i) =>
            `<div class="worker ${i < (m.processing ?? 0) ? "busy" : ""}" title="обробник ${i + 1}">${i + 1}</div>`).join("");

        $("m-accepted").textContent = fmt(m.accepted);
        $("m-rejected").textContent = fmt(m.rejected);
        $("m-processing").textContent = fmt(m.processing);
        $("m-done").textContent = fmt(m.outcomes?.done);
        $("m-domain").textContent = fmt(m.outcomes?.rejected);
        $("m-failed").textContent = fmt(m.outcomes?.failed);
        $("m-http").textContent = fmt(m.latency_ms?.p95);
        $("l1-mode").textContent = m.resource_mode ?? "?";

        $("l1-timing").innerHTML = INTERVALS.map(([key, name]) => {
            const t = m.timing_ms?.[key] ?? {};
            return `<tr><td>${name}</td><td class="num">${fmt(t.n)}</td><td class="num">${fmt(t.p50)}</td>
                    <td class="num">${fmt(t.p95)}</td><td class="num">${fmt(t.p99)}</td></tr>`;
        }).join("");
        return m;
    } catch {
        return null; // статус API показує шапка
    }
}
