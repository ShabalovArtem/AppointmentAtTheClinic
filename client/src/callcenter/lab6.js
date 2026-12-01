// ЛР6: координатор.
import {$} from "../core/dom.js";
import {call} from "./api.js";
import {explain, into, showJson} from "./ui.js";

export async function refreshCoordinator() {
    try {
        const {data} = await call("GET", "/v1/coordinator");
        $("l6-owner").textContent = data.owner ?? "—";
        $("l6-gen").textContent = data.generation ?? "—";
    } catch (error) {
        $("l6-owner").textContent = "—";
        showJson($("l6-out"), explain(error), true);
    }
}
$("l6-coord").onclick = refreshCoordinator;
$("l6-history").onclick = () => into($("l6-out"), "GET", "/v1/history");
$("l6-check").onclick = () => into($("l6-out"), "GET", "/v1/history/check");
