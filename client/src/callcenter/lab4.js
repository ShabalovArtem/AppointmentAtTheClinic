// ЛР4: звіт і еталон.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {explain, fmt, showJson} from "./ui.js";

const reportKey = (row) => `${row.doctor_id}|${row.weekday ?? row.day_of_week}`;

function renderReport(rows) {
    $("l4-rows").innerHTML = rows?.length
        ? rows.map((r) => `<tr><td>${esc(r.doctor_id)}</td><td>${esc(r.weekday ?? r.day_of_week)}</td>
            <td class="num">${fmt(r.visits)}</td><td class="num">${fmt(r.no_shows)}</td>
            <td class="num">${r.no_show_share === undefined ? "—" : (100 * r.no_show_share).toFixed(2) + " %"}</td></tr>`).join("")
        : `<tr class="empty"><td colspan="5">Немає рядків</td></tr>`;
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
        $("l4-status").textContent = `Стан: ${data.job?.state ?? data.state ?? "?"}`;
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
            else if (row.visits !== other.visits || row.no_shows !== other.no_shows
                || Math.abs(row.no_show_share - other.no_show_share) > 1e-9) diffs.push({key: reportKey(row), report: row, reference: other});
            ref.delete(reportKey(row));
        }
        for (const key of ref.keys()) diffs.push({key, problem: "немає у звіті"});
        showJson($("l4-out"), {groups_report: report.rows?.length ?? 0, groups_reference: reference.rows?.length ?? 0, match: diffs.length === 0, diffs: diffs.slice(0, 20)}, diffs.length > 0);
    } catch (error) {
        showJson($("l4-out"), explain(error), true);
    }
};
