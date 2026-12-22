// Сайт пацієнта. Відповіді читаються за відомими полями — додаткові поля нічого не ламають (О1.7).
import {$} from "../core/dom.js";
import {watchHealth} from "../core/health.js";
import {openAccess} from "./access.js";
import {API} from "./api.js";
import {startAuth} from "./auth.js";
import {loadAllBookings} from "./bookings.js";
import {loadDoctors} from "./catalog.js";
import {onNotification, setNotificationsUser} from "./notifications.js";
import {loadPresence} from "./presence.js";
import {loadRegistry} from "./registry.js";
import "./trace.js";

const onOpen = {mine: loadAllBookings, registry: () => { loadRegistry(); loadPresence(); }, access: openAccess};
const tabs = [...document.querySelectorAll(".subtabs button")];

function openPane(name) {
    tabs.forEach((b) => b.setAttribute("aria-selected", String(b.dataset.pane === name)));
    document.querySelectorAll(".pane").forEach((p) => p.classList.toggle("active", p.id === name));
    onOpen[name]?.();
}

/** Вкладки за роллю; якщо поточна стала недоступною — каталог. */
function applyRole(user) {
    setNotificationsUser(user);
    loadPresence();
    for (const tab of tabs) {
        const {role} = tab.dataset;
        tab.hidden = Boolean(role) && user?.role !== role;
    }
    const active = tabs.find((b) => b.getAttribute("aria-selected") === "true");
    if (!active || active.hidden) openPane("catalog");
    else onOpen[active.dataset.pane]?.();
}

// сповіщення про записи — оновити «Мої записи», якщо вкладку відкрито
let reloadTimer = null;
onNotification((item) => {
    if (!/^(booking|coverage|doctor|state)\./.test(item.kind)) return;
    clearTimeout(reloadTimer);
    reloadTimer = setTimeout(() => $("mine").classList.contains("active") && loadAllBookings(), 300);
});

export function startSite() {
    tabs.forEach((b) => (b.onclick = () => openPane(b.dataset.pane)));
    watchHealth($("web-pill"), API, {everyMs: 5000});
    loadDoctors();
    startAuth(applyRole);
}
