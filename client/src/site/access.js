// О3.4: спроби отримати чужий об'єкт і виконати функцію персоналу. Рішення ухвалює сервер, а не прихована кнопка.
import {$, esc} from "../core/dom.js";
import {createClient, Problem} from "../core/http.js";
import {API, call} from "./api.js";
import {currentUser} from "./auth.js";
import {foreignBookingId} from "./bookings.js";

const MISSING_BOOKING = "bk-no-such-booking";
const MISSING_DAY = "no-such-day"; // дня немає, тож навіть реєстратор нічого не закриє: 403 пацієнту, 404 реєстратору

const anonymous = createClient({base: API, authHeaders: () => ({})});

const bookingPath = () => `/v1/bookings/${encodeURIComponent($("access-booking").value.trim())}`;

const SCENARIOS = {
    foreign: {
        title: "Чужий запис", expected: 404, needsBooking: true,
        run: () => call("GET", bookingPath()),
    },
    missing: {
        title: "Відсутній запис", expected: 404,
        run: () => call("GET", `/v1/bookings/${MISSING_BOOKING}`),
    },
    fields: {
        title: "Зміна власника, стану й версії", expected: 422, needsBooking: true,
        run: () => call("PATCH", bookingPath(), {
            body: {patient_id: "p-1001", status: "confirmed", version: "99"}, headers: {"If-Match": '"1"'},
        }),
    },
    staff: {
        title: "Функція персоналу", expected: 403,
        run: () => call("POST", `/v1/doctor-days/${MISSING_DAY}/close`),
    },
    header: {
        title: "X-User-Id замість токена", expected: 0, guest: true,
        // заголовка немає серед дозволених у CORS, тому браузер зупиняє запит ще на preflight; 401 — access_check.py
        run: () => anonymous.call("GET", "/v1/bookings", {headers: {"X-User-Id": "p-1001"}}),
    },
    guest: {
        title: "Без входу", expected: 401, guest: true,
        run: () => anonymous.call("GET", "/v1/bookings"),
    },
};

function showResult({title, expected, guest}, status, detail) {
    const row = document.createElement("tr");
    row.innerHTML = `<td>${esc(title)}</td><td>${esc(guest ? "гість" : currentUser().login)}</td>
        <td><span class="badge ${status === expected ? "ok" : "bad"}">${status || "без відповіді"}</span></td><td>${esc(detail)}</td>`;
    const rows = $("access-results");
    if (rows.firstElementChild?.classList.contains("empty")) rows.innerHTML = "";
    rows.prepend(row);
}

/** Чого бракує, щоб спроба справді перевіряла доступ. */
function obstacle({guest, needsBooking, expected}) {
    if (guest) return "";
    if (!currentUser()) return "Увійдіть як пацієнт: без входу сервер відмовляє раніше, ніж перевіряє права.";
    if (expected === 403 && currentUser().role === "staff") return "Реєстратору ця функція дозволена: увійдіть як пацієнт.";
    if (needsBooking && !$("access-booking").value.trim()) return "Вкажіть ідентифікатор запису іншого пацієнта.";
    return "";
}

async function run(name) {
    const scenario = SCENARIOS[name];
    const reason = obstacle(scenario);
    $("access-hint").textContent = reason;
    if (reason) return;
    try {
        const {status} = await scenario.run();
        showResult(scenario, status, "запит виконано");
    } catch (error) {
        if (error instanceof Problem) showResult(scenario, error.status, error.body?.title ?? "");
        else showResult(scenario, 0, "браузер не надіслав запит: CORS не дозволяє цього заголовка або немає зв'язку");
    }
}

$("access-actions").onclick = (event) => {
    const name = event.target.dataset?.scenario;
    if (name) run(name);
};

let suggested = "";

/** Підставляє запис іншого пацієнта, який переглядали в цій вкладці; введене вручну не змінює. */
export function openAccess() {
    const field = $("access-booking");
    if (field.value && field.value !== suggested) return;
    suggested = foreignBookingId() ?? "";
    field.value = suggested;
}
