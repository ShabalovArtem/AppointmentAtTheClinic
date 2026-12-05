// ЛР3: ресурс після відмови, незавершені задачі Ray.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {refreshMetrics} from "./lab1.js";
import {explain, showJson} from "./ui.js";

$("l3-check").onclick = async () => {
    try {
        const {data: d} = await call("GET", `/v1/doctor-day/${encodeURIComponent($("l3-day").value)}`);
        $("l3-res").innerHTML = `<p>slots_taken <b>${d.slots_taken}</b>, записів <b>${d.bookings}</b>, інваріант
            ${d.invariant_ok ? `<span class="badge ok">виконано</span>` : `<span class="badge bad">порушено</span>`}</p>`;
    } catch (error) {
        $("l3-res").innerHTML = `<p class="hint">${esc(explain(error))}</p>`;
    }
};
$("l3-metrics").onclick = async () => {
    const m = await refreshMetrics() ?? {};
    showJson($("l3-out"), {
        execution: m.execution ?? "local",
        ray_in_flight: m.ray_in_flight, in_flight_limit: m.in_flight_limit, ray_max_in_flight: m.ray_max_in_flight,
        ray_submitted: m.ray_submitted, queue_length: m.queue_length, queue_capacity: m.queue_capacity,
        rejected_429: m.rejected, outcomes: m.outcomes,
    });
};
