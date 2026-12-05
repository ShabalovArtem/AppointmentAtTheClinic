// Адреса вигляду #розділ або #розділ/вкладка: #site, #call-center/lab2.
const sections = [...document.querySelectorAll(".section")];
const switches = [...document.querySelectorAll(".sections button")];
const listeners = new Map();
let current = null;

const parse = () => location.hash.slice(1).split("/");

export const isActive = (name) => current === name;

/** fn(вкладка | undefined) — розділ відкрито або змінено його вкладку. */
export const onSection = (name, fn) => listeners.set(name, fn);

/** Фіксує вкладку в адресі без нового запису в історії. */
export const setTab = (section, tab) => history.replaceState(null, "", `#${section}/${tab}`);

function apply() {
    const [requested, tab] = parse();
    current = sections.some((s) => s.dataset.section === requested) ? requested : sections[0].dataset.section;
    for (const s of sections) s.classList.toggle("active", s.dataset.section === current);
    for (const b of switches) b.setAttribute("aria-selected", String(b.dataset.open === current));
    for (const el of document.querySelectorAll("[data-only]")) el.hidden = el.dataset.only !== current;
    listeners.get(current)?.(tab);
}

export function startRouter() {
    for (const b of switches) b.onclick = () => { location.hash = b.dataset.open; };
    window.addEventListener("hashchange", apply);
    apply();
}
