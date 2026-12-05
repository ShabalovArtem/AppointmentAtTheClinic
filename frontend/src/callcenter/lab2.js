// ЛР2: розрахунок і гістограма.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {explain, fmt, into} from "./ui.js";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let computeId = null;

$("l2-run").onclick = async () => {
    const body = {
        a: Number($("l2-a").value), b: Number($("l2-b").value), n: Number($("l2-n").value),
        workers: Number($("l2-workers").value), method: $("l2-method").value, mode: $("l2-mode").value,
        ...($("l2-async").checked ? {async: true} : {}),
    };
    $("l2-summary").innerHTML = `<p class="hint">Обчислення…</p>`;
    let reply = await into($("l2-out"), "POST", "/v1/compute", body);
    if (!reply) return void ($("l2-summary").innerHTML = "");
    computeId = reply.data.id ?? null;
    $("l2-cancel").disabled = !computeId;
    while (computeId && reply.data.state === "running") {
        await sleep(500);
        reply = await into($("l2-out"), "GET", `/v1/compute/${encodeURIComponent(computeId)}`);
        if (!reply) break;
    }
    $("l2-cancel").disabled = true;
    const r = reply?.data?.result;
    $("l2-summary").innerHTML = r ? `<div class="stats" style="margin-bottom:12px">
        <div class="stat"><b>${Number(r.value).toPrecision(10)}</b><small>значення</small></div>
        <div class="stat"><b>${Number(r.reference).toPrecision(10)}</b><small>еталон</small></div>
        <div class="stat ${r.within_tolerance ? "ok" : "bad"}"><b>${Number(r.relative_error).toExponential(2)}</b><small>відн. похибка (допуск ${r.tolerance})</small></div>
        <div class="stat"><b>${fmt(r.wall_s)}</b><small>час, с</small></div>
        <div class="stat"><b>${fmt(r.workers)}</b><small>процесів</small></div>
        ${r.avg_wait_min !== undefined ? `<div class="stat"><b>${Number(r.avg_wait_min).toFixed(1)} хв</b><small>сер. час у черзі (Літтл)</small></div>` : ""}
        ${r.lost_update ? `<div class="stat ${r.lost_update.lost_share > 0 ? "bad" : "ok"}"><b>${(100 * r.lost_update.lost_share).toFixed(2)} %</b><small>втрачено оновлень</small></div>` : ""}
        </div>` : "";
};

$("l2-cancel").onclick = () => computeId && into($("l2-out"), "DELETE", `/v1/compute/${encodeURIComponent(computeId)}`);

$("l2-hist").onclick = async () => {
    const view = $("l2-hist-view");
    try {
        const {data} = await call("GET", "/v1/histogram");
        const h = data.histogram ?? data;
        const entries = Array.isArray(h) ? h.map((v, i) => [i, v]) : Object.entries(h);
        const max = Math.max(1, ...entries.map(([, v]) => Number(v)));
        view.innerHTML = entries.map(([k, v]) => `<div class="row" style="margin:2px 0">
            <span style="width:56px;font-size:12px">${esc(k)} хв</span>
            <div class="bar" style="flex:1;height:14px"><div style="width:${(100 * v) / max}%"></div></div>
            <span style="width:60px;text-align:right;font-size:12px">${fmt(Number(v))}</span></div>`).join("");
    } catch (error) {
        view.innerHTML = `<p class="hint">${esc(explain(error))}</p>`;
    }
};
