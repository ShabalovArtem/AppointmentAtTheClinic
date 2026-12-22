// О5.4: сповіщення наживо через WebSocket або SSE (Д5.3), історія, повторне підключення й дочитування пропущеного (О5.3).
//
// Канал обирає прапорець notification-channel (Д6.3, GET /v1/client-config); без відповіді - WebSocket.
// SSE дочитує історію на сервері від ?after=, тож межу й сторінки історії клієнт читає лише для WebSocket.
// Підключення: квиток (POST /v1/ws-tickets, звичайний запит з токеном) → new WebSocket(…?ticket=).
// Після кадру ready підписку вже встановлено: живі сповіщення накопичуються в буфері, поки клієнт читає межу
// (head) і історію до неї; потім накопичені застосовуються без повторів. Позиції суцільні, тож:
//   позиція ≤ курсора — повтор, відкидається; позиція > курсор + 1 — прогалина, дочитується з історії.
// Курсор — остання ЗАСТОСОВАНА позиція; він ніколи не перестрибує прогалину.
// Розрив (обрив, 1013 — повільний клієнт, 4000 — немає pong) → нове підключення з паузою й розсіюванням
// і дочитування від курсора. 1008 — сесію завершено: без повторного підключення.
// 410 (Д5.8) — історію після курсора видалено: стан записів завантажується заново, курсор — з межі видалення.
import {WEB_API} from "../core/config.js";
import {$, esc} from "../core/dom.js";
import {Problem} from "../core/http.js";
import {call} from "./api.js";
import {openSse, openWebSocket} from "./channels.js";
import {momentText} from "./format.js";

const HISTORY = 20;          // скільки останніх сповіщень показати після входу
const PAGE = 50;
const RECONNECT = {baseMs: 500, capMs: 15_000};
const SILENCE = 2.25;        // мовчання довше за SILENCE × heartbeat_s — з'єднання розірване (Д5.5)

const state = {
    user: null, socket: null, channel: "ws", cursor: null, items: [], buffer: [], syncing: false, instance: "",
    attempt: 0, timer: null, lastFrame: 0, heartbeatS: 20, applied: 0, duplicates: 0, gaps: 0, reconnects: 0,
};
const listeners = [];

/** fn(item) після кожного застосованого сповіщення (наприклад, оновити «Мої записи»). */
export const onNotification = (fn) => listeners.push(fn);

const TEXT = {
    "coverage.approved": (p) => `Поліс підтверджено: запис ${p.booking_id} підтверджено`,
    "coverage.rejected": (p) => `Перевірка поліса: відмова (${p.detail ?? p.reason ?? ""}), запис ${p.booking_id} — ${p.booking_status ?? ""}`,
    "booking.cancelled": (p) => `Записи ${(p.booking_ids ?? []).join(", ")} скасовано: ${p.reason === "day-closed" ? "день прийому закрито" : p.reason ?? ""}`,
    "doctor.delayed": (p) => p.delay_min
        ? `${p.doctor_name ?? "Лікар"} затримується на ${p.delay_min} хв: прийом з ${momentText(p.starts_at, p.clinic_tz)}`
        : `${p.doctor_name ?? "Лікар"} приймає за розкладом: з ${momentText(p.starts_at, p.clinic_tz)}`,
    "demo.message": (p) => `Тестове сповіщення №${p.n}`,
};

function render(status) {
    const panel = $("notif");
    if (status !== undefined) $("notif-status").innerHTML = status;
    panel.dataset.cursor = state.cursor ?? "";
    panel.dataset.instance = state.instance;
    panel.dataset.channel = state.channel;
    $("notif-stats").textContent = `позиція ${state.cursor ?? "—"} · застосовано ${state.applied} · повторів відкинуто ${state.duplicates}`
        + ` · прогалин дочитано ${state.gaps} · перепідключень ${state.reconnects}`;
    $("notif-list").innerHTML = state.items.length ? state.items.map((n) => `<li data-position="${esc(n.position)}">
        <span class="mono">#${esc(n.position)}</span> ${esc((TEXT[n.kind] ?? (() => n.kind))(n.payload ?? {}))}
        <small class="muted">${esc(new Date(n.created_at).toLocaleTimeString("uk-UA"))}</small></li>`).join("")
        : `<li class="muted">Сповіщень немає</li>`;
}

function apply(item) {
    state.cursor = item.position;
    state.applied += 1;
    state.items = [item, ...state.items].slice(0, 50);
    listeners.forEach((fn) => fn(item));
}

/** Історія після курсора до позиції upTo включно (сторінками). */
async function readHistory(upTo) {
    while (state.cursor < upTo) {
        let data;
        try {
            ({data} = await call("GET", `/v1/me/notifications?after=${state.cursor}&limit=${PAGE}`));
        } catch (error) {
            if (error instanceof Problem && error.status === 410) {
                await staleCursor(error.body);
                continue;
            }
            throw error;
        }
        data.items.forEach((item) => (item.position > state.cursor ? apply(item) : (state.duplicates += 1)));
        if (!data.items.length) break;
    }
}

/** Д5.8: частини історії вже немає — завантажити актуальний стан і продовжити з межі видалення. */
async function staleCursor(body) {
    state.cursor = body?.trimmed ?? 0;
    listeners.forEach((fn) => fn({kind: "state.reload"}));
    render(`<span class="badge rejected">410</span> частину історії видалено за строком — стан записів оновлено`);
}

const live = () => render(`<span class="badge ok">наживо</span> ${esc(state.instance)} · ${state.channel === "sse" ? "SSE" : "WebSocket"}`);

/** Перша позиція показу: лише останні HISTORY сповіщень. */
async function initCursor() {
    const {data: head} = await call("GET", "/v1/me/notifications/head");
    if (state.cursor === null) state.cursor = Math.max(head.trimmed, head.position - HISTORY);
    return head.position;
}

/** Після ready: межа, історія до неї, далі накопичені живі сповіщення. */
async function sync() {
    const socket = state.socket;
    try {
        await readHistory(await initCursor());
        drain();
        if (state.socket === socket) live();
    } catch {
        socket?.close(4001, "sync-failed"); // історію не прочитано — нове підключення почне з того самого курсора
    }
}

/** Накопичені й живі сповіщення: повтори — відкинути, прогалину — дочитати з історії. */
function drain() {
    state.buffer.sort((a, b) => a.position - b.position);
    while (state.buffer.length) {
        const next = state.buffer[0];
        if (next.position <= state.cursor) {
            state.buffer.shift();
            state.duplicates += 1;
        } else if (next.position === state.cursor + 1) {
            apply(state.buffer.shift());
        } else {
            state.gaps += 1;
            state.syncing = true;
            readHistory(next.position - 1).then(() => { state.syncing = false; drain(); }, () => state.socket?.close(4001, "gap"));
            render();
            return;
        }
    }
    state.syncing = false;
    render();
}

function onFrame(frame) {
    state.lastFrame = Date.now();
    if (frame.type === "ready") {
        state.instance = frame.instance;
        state.heartbeatS = frame.heartbeat_s || 20;
        state.attempt = 0;
        if (state.channel === "sse") return live();
        state.syncing = true;
        render(`синхронізація історії · ${esc(frame.instance)}`);
        return sync();
    }
    if (frame.type === "stale-cursor") return staleCursor(frame);
    if (frame.type === "notification") {
        state.buffer.push(frame);
        if (!state.syncing) drain();
    }
}

const CLOSE_UA = {1008: "сесію завершено", 1012: "шлюз перезапускається", 1013: "сервер перевантажено або клієнт не встигав читати", 1006: "з'єднання розірвано", 4000: "немає відповіді на ping"};

function onClose(socket, event) {
    if (state.socket !== socket) return;
    state.socket = null;
    if (event.code === 1008 || !state.user) {
        render(`<span class="badge rejected">${esc(event.code)}</span> з'єднання закрито: ${esc(event.reason || CLOSE_UA[event.code] || "вихід")}`);
        return;
    }
    const delay = Math.random() * Math.min(RECONNECT.capMs, RECONNECT.baseMs * 2 ** state.attempt);
    state.attempt += 1;
    render(`<span class="badge processing">${esc(event.code)}</span> ${esc(CLOSE_UA[event.code] ?? "з'єднання розірвано")}`
        + ` — нове підключення через ${(delay / 1000).toFixed(1)} с`);
    state.timer = setTimeout(connect, delay);
}

async function connect() {
    state.timer = null;
    if (!state.user || state.socket) return;
    let ticket;
    try {
        state.channel = await chooseChannel();
        if (state.channel === "sse" && state.cursor === null) await initCursor();
        ({data: {ticket}} = await call("POST", "/v1/ws-tickets", {body: {}}));
    } catch (error) {
        if (error instanceof Problem && error.status === 401) return render("вхід потрібен для сповіщень");
        return onClose(null, {code: 0});
    }
    if (!state.user || state.socket) return;
    state.lastFrame = Date.now();
    state.buffer = [];
    if (state.instance) state.reconnects += 1;
    const query = `ticket=${encodeURIComponent(ticket)}`;
    const handlers = {
        onFrame: (frame) => state.socket === socket && onFrame(frame),
        onClose: (event) => onClose(socket, event),
    };
    const socket = state.channel === "sse"
        ? openSse(`${WEB_API}/v1/sse?${query}&after=${state.cursor}`, handlers)
        : openWebSocket(`${WEB_API}/v1/ws?${query}`, handlers);
    state.socket = socket;
}

/** Прапорець - необов'язкова залежність: сервер без маршруту чи без flagd лишає WebSocket. */
async function chooseChannel() {
    try {
        return (await call("GET", "/v1/client-config")).data.notification_channel === "sse" ? "sse" : "ws";
    } catch (error) {
        if (error instanceof Problem && error.status === 401) throw error;
        return "ws";
    }
}

// Д5.5: браузер не бачить ping-кадрів протоколу, тому мовчання сервера рахує сам клієнт
setInterval(() => {
    const s = state.socket;
    if (s?.isOpen() && Date.now() - state.lastFrame > SILENCE * state.heartbeatS * 1000) {
        s.close(4000, "no-ping");
    }
}, 5_000);

/** Вхід — підключитися. Вихід (user = null): з'єднання НЕ закривається клієнтом — його закриває шлюз
 *  кодом 1008 за сигналом маршруту виходу (видно в панелі); якщо сигнал не дійшов за 5 с — закриваємо самі. */
export function setNotificationsUser(user) {
    if (user?.id === state.user?.id) return;
    clearTimeout(state.timer);
    const old = state.socket;
    if (!user) {
        state.user = null;
        if (old) setTimeout(() => old.isOpen() && old.close(1000, "logout"), 5_000);
        return;
    }
    old?.close(1000, "user-changed");
    Object.assign(state, {user, socket: null, cursor: null, items: [], buffer: [], instance: "", attempt: 0,
        applied: 0, duplicates: 0, gaps: 0, reconnects: 0});
    $("notif").hidden = false;
    render("підключення…");
    connect();
}
