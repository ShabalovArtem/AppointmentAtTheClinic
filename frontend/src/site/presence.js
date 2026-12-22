// Д5.2: присутність у мережі. Персонал бачить користувачів зі з'єднанням, пацієнт - лише чи є в мережі реєстратура.
import {$, esc} from "../core/dom.js";
import {call} from "./api.js";
import {currentUser} from "./auth.js";

const EVERY_MS = 10_000;
const ROLE = {staff: "реєстратура", patient: "пацієнт"};

function row(p) {
    const seen = p.last_seen_at ? new Date(p.last_seen_at).toLocaleTimeString("uk-UA") : "—";
    return `<tr data-user="${esc(p.user_id)}"><td>${esc(p.name)}</td><td>${esc(ROLE[p.role] ?? p.role)}</td>
        <td><span class="badge ${p.online ? "ok" : "rejected"}">${p.online ? "у мережі" : "не в мережі"}</span></td>
        <td class="num">${esc(p.connections)}</td><td>${esc(seen)}</td></tr>`;
}

export async function loadPresence() {
    const user = currentUser();
    if (!user) return;
    try {
        if (user.role === "staff") {
            const {data} = await call("GET", "/v1/presence");
            $("presence-count").textContent = data.online;
            $("presence-rows").innerHTML = data.items.map(row).join("") || `<tr class="empty"><td colspan="5">—</td></tr>`;
        } else {
            const {data} = await call("GET", "/v1/presence/registry");
            $("registry-online").textContent = `Реєстратура ${data.online ? "на зв'язку" : "не в мережі"}`;
        }
    } catch {
        // присутність - довідкова: без Redis сторінка працює далі, лише не показує застаріле
        $("registry-online").textContent = "";
        $("presence-count").textContent = "—";
    }
}

setInterval(() => document.visibilityState === "visible" && loadPresence(), EVERY_MS);
