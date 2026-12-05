// ЛР4: звіт і еталон.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {explain, fmt, showJson} from "./ui.js";

const reportKey = (row) => `${row.doctor_id}|${row.weekday}`;
const EXACT = ["specialty", "visits", "no_shows", "attended", "late_sum"];  // цілі поля - точно
const TOLERANCE = 1e-9;  // частки й середні - з допуском (О4.3)
const near = (a, b) => (a === null && b === null) || (a !== null && b !== null && Math.abs(a - b) <= TOLERANCE);

function renderReport(rows) {
    $("l4-rows").innerHTML = rows?.length
        ? rows.map((r) => `<tr><td>${esc(r.doctor_id)}</td><td>${esc(r.weekday)}</td>
            <td class="num">${fmt(r.visits)}</td><td class="num">${fmt(r.no_shows)}</td>
            <td class="num">${(100 * r.no_show_share).toFixed(2)} %</td>
            <td class="num">${r.avg_late_min === null ? "—" : r.avg_late_min.toFixed(2)}</td></tr>`).join("")
        : `<tr class="empty"><td colspan="6">Немає рядків</td></tr>`;
}

$("l4-refresh").onclick = async () => {
    try {
        const {data} = await call("POST", "/v1/reports/main/refresh");
        $("l4-status").textContent = `Запущено: ${JSON.stringify(data)}`;
    } catch (error) {
        $("l4-status").textContent = explain(error);
    }
};
$("l4-get").onclick = async () => {
    try {
        const {data} = await call("GET", "/v1/reports/main");
        const p = data.published;
        $("l4-status").textContent = `Стан: ${data.state}` + (p ? `; опубліковано ${p.run} (набір ${p.dataset}, ${p.groups} груп, ${p.seconds} с)` : "");
        renderReport(data.rows);
    } catch (error) {
        $("l4-status").textContent = explain(error);
    }
};
$("l4-compare").onclick = async () => {
    try {
        const [{data: report}, {data: reference}] = await Promise.all([
            call("GET", "/v1/reports/main"), call("GET", "/v1/reports/main/reference")]);
        const ref = new Map((reference.rows ?? []).map((r) => [reportKey(r), r]));
        const diffs = [];
        for (const row of report.rows ?? []) {
            const other = ref.get(reportKey(row));
            if (!other) diffs.push({key: reportKey(row), problem: "немає в еталоні"});
            else if (EXACT.some((f) => row[f] !== other[f]) || !near(row.no_show_share, other.no_show_share)
                || !near(row.avg_late_min, other.avg_late_min)) diffs.push({key: reportKey(row), report: row, reference: other});
            ref.delete(reportKey(row));
        }
        for (const key of ref.keys()) diffs.push({key, problem: "немає у звіті"});
        showJson($("l4-out"), {dataset: reference.dataset, groups_report: report.rows?.length ?? 0,
            groups_reference: reference.rows?.length ?? 0, match: diffs.length === 0,
            visits_report: (report.rows ?? []).reduce((s, r) => s + r.visits, 0), reference_stats: reference.stats,
            diffs: diffs.slice(0, 20)}, diffs.length > 0);
    } catch (error) {
        showJson($("l4-out"), explain(error), true);
    }
};
