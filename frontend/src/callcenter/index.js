// Кол-центр і лабораторні DPC: вкладки ЛР1–ЛР6 поверх маршрутів DPC/openapi.yaml.
import {$} from "../core/dom.js";
import {watchHealth} from "../core/health.js";
import {isActive, onSection, setTab} from "../core/router.js";
import {local} from "../core/storage.js";
import {API, getToken, setToken} from "./api.js";
import {loadDays, pollPending, refreshMetrics, refreshResource} from "./lab1.js";
import "./lab2.js";
import "./lab3.js";
import "./lab4.js";
import "./lab5.js";
import {refreshCoordinator} from "./lab6.js";

const SECTION = "call-center";
const TAB_KEY = "dpc.tab";
const tabs = [...document.querySelectorAll("nav.tabs button")];
const isTab = (name) => tabs.some((t) => t.dataset.tab === name);
// Прихований розділ не опитує бек.
const isOpen = (lab) => isActive(SECTION) && $(lab).classList.contains("active");

function openTab(name) {
    for (const tab of tabs) tab.setAttribute("aria-selected", String(tab.dataset.tab === name));
    for (const lab of document.querySelectorAll(".lab")) lab.classList.toggle("active", lab.id === name);
    local.set(TAB_KEY, name);
    setTab(SECTION, name);
    if (name !== "lab1") return;
    refreshMetrics();
    refreshResource();
}

function open(tab) {
    const saved = local.get(TAB_KEY);
    openTab([tab, saved].find(isTab) ?? "lab1");
    if (!$("l1-day").value) loadDays().then(refreshResource);
}

export function startCallCenter() {
    const token = $("token");
    token.value = getToken();
    token.onchange = () => {
        setToken(token.value.trim());
        loadDays().then(refreshResource);
    };
    for (const tab of tabs) tab.onclick = () => openTab(tab.dataset.tab);
    onSection(SECTION, open);

    watchHealth($("dpc-pill"), API, {everyMs: 3000, onLatency: (ms) => ($("m-health").textContent = ms.toFixed(1))});
    setInterval(() => isOpen("lab1") && refreshMetrics(), 600);
    setInterval(pollPending, 1000);
    setInterval(() => isOpen("lab6") && $("l6-auto").checked && refreshCoordinator(), 1000);
}
