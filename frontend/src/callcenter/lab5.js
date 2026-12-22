// ЛР5: панель вікон.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {explain, fmt, into, showJson} from "./ui.js";

const windowKey = (w) => `${w.doctor_id}|${w.window_start}`;
function renderWindows(windows) {
    $("l5-rows").innerHTML = windows?.length
        ? windows.map((w) => `<tr><td>${esc(w.doctor_id)}</td><td class="mono">${esc(w.window_start)} – ${esc(w.window_end ?? "")}</td>
            <td class="num">${fmt(w.late_arrivals)} з ${fmt(w.arrivals)}</td>
            <td>${w.delay_signal ? `<span class="badge bad">затримка прийому</span>` : ""}</td></tr>`).join("")
        : `<tr class="empty"><td colspan="4">Немає вікон</td></tr>`;
}
for (const [button, path] of [["l5-panel", "/v1/panel"], ["l5-batch", "/v1/panel/batch"]]) {
    $(button).onclick = async () => {
        const reply = await into($("l5-out"), "GET", path);
        if (reply) renderWindows(reply.data.windows);
    };
}
$("l5-compare").onclick = async () => {
    try {
        const [{data: stream}, {data: batch}] = await Promise.all([call("GET", "/v1/panel"), call("GET", "/v1/panel/batch")]);
        const b = new Map((batch.windows ?? []).map((w) => [windowKey(w), w]));
        const same = (w, x) => x && x.arrivals === w.arrivals && x.late_arrivals === w.late_arrivals;
        const diffs = (stream.windows ?? []).filter((w) => !same(w, b.get(windowKey(w)))).map(windowKey);
        showJson($("l5-out"), {stream: stream.windows?.length ?? 0, batch: batch.windows?.length ?? 0, differ: diffs}, diffs.length > 0);
    } catch (error) {
        showJson($("l5-out"), explain(error), true);
    }
};
