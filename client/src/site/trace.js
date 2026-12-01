// Журнал запитів і схема «Як це працює».
import {$, esc} from "../core/dom.js";
import {API, onCall} from "./api.js";

$("api-addr").textContent = API;
let flashTimer;
onCall(({method, path, status, instance, requestId}) => {
    const line = document.createElement("div");
    line.title = requestId ? `X-Request-ID: ${requestId}` : "";
    line.innerHTML = `<span>${new Date().toLocaleTimeString("uk-UA")}</span><span>${esc(method)}</span>
        <span>${esc(path)}</span><span class="s${String(status)[0]}">${status || "—"}</span><span>${esc(instance ?? "")}</span>`;
    const log = $("reqlog");
    if (log.firstElementChild?.classList.contains("muted")) log.innerHTML = "";
    log.prepend(line);
    while (log.childElementCount > 80) log.lastElementChild.remove();

    if (instance) $("instance-pill").textContent = instance;
    clearTimeout(flashTimer);
    const clear = () => {
        document.querySelectorAll(".diagram .hit").forEach((n) => n.classList.remove("hit"));
        document.querySelectorAll(".diagram .flow").forEach((n) => n.classList.remove("flow"));
    };
    clear();
    const nodes = ["n-browser", "n-nginx"];
    const lines = ["f1"];
    if (instance === "app-a" || instance === "app-b") {
        nodes.push(`n-${instance}`, "n-db");
        lines.push(instance === "app-a" ? "fa" : "fb", instance === "app-a" ? "fa2" : "fb2");
    }
    nodes.forEach((id) => $(id)?.classList.add("hit"));
    lines.forEach((id) => $(id)?.classList.add("flow"));
    flashTimer = setTimeout(clear, 1600);
});
