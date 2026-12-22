// Вхід, реєстрація, вихід і відновлення сесії.
// Токен — у sessionStorage: лише ця вкладка й це походження, зникає із закриттям вкладки. Браузер не надсилає
// його сам, тож стороння сторінка не має чим підписати запит; від XSS захищає екранування (esc) усіх даних.
import {$, esc} from "../core/dom.js";
import {Problem} from "../core/http.js";
import {session} from "../core/storage.js";
import {call, isCurrentAuth, onCall, setToken} from "./api.js";
import {okHtml, problemHtml} from "./format.js";
import {finishOidc, startOidc} from "./oidc.js";

let me = null; // {id, login, name, role}
let onUserChange = () => {};

export const currentUser = () => me;

const TOKEN_KEY = "web.token";

function showAuth(view) {
    $("login-view").hidden = view !== "login";
    $("register-view").hidden = view !== "register";
    $("me-view").hidden = view !== "me";
}

function applyUser(user) {
    me = user;
    if (user) {
        $("me-name").textContent = user.name;
        $("me-info").textContent = `${user.role === "staff" ? "реєстратор" : "пацієнт"} · ${user.login} · ${user.id}`;
        showAuth("me");
    } else {
        showAuth("login");
    }
    onUserChange(user);
}

/** Завершує сесію, яку не вдалося перевірити після перезавантаження сторінки, щоб вона не лишилась на сервері. */
function discardUnverified() {
    const token = session.get(TOKEN_KEY);
    if (token) call("POST", "/v1/auth/logout", {headers: {Authorization: `Bearer ${token}`}}).catch(() => {});
}

function startSession(data) {
    discardUnverified();
    setToken(data.access_token);
    session.set(TOKEN_KEY, data.access_token);
    applyUser(data.user);
}

function endSession(message = "") {
    setToken(null);
    session.set(TOKEN_KEY, null);
    $("auth-result").innerHTML = message && `<div class="problem-box">${esc(message)}</div>`;
    applyUser(null);
}

// Сесія минула або її завершено на сервері: наступний запит отримує 401.
onCall(({status, path, auth}) => {
    if (status === 401 && me && isCurrentAuth(auth) && path !== "/v1/auth/logout") endSession("Сесію завершено. Увійдіть знову.");
});

$("login-form").onsubmit = async (event) => {
    event.preventDefault();
    const form = new FormData(event.target);
    $("auth-result").innerHTML = "";
    try {
        const {data} = await call("POST", "/v1/auth/login", {body: {login: form.get("login").trim(), password: form.get("password")}});
        event.target.reset();
        startSession(data);
    } catch (error) {
        $("auth-result").innerHTML = problemHtml(error);
    }
};

$("register-form").onsubmit = async (event) => {
    event.preventDefault();
    const form = new FormData(event.target);
    $("auth-result").innerHTML = "";
    if (form.get("password") !== form.get("password2")) {
        $("auth-result").innerHTML = `<div class="problem-box">Паролі не збігаються</div>`;
        return;
    }
    try {
        const {data} = await call("POST", "/v1/auth/register", {
            body: {name: form.get("name").trim(), login: form.get("login").trim(), password: form.get("password")},
        });
        event.target.reset();
        startSession(data);
        $("auth-result").innerHTML = okHtml(`<b>201 · Обліковий запис створено.</b> Вітаємо, ${esc(data.user.name)}! Тепер можна записатися до лікаря.`);
    } catch (error) {
        $("auth-result").innerHTML = problemHtml(error);
    }
};

$("oidc-login").onclick = async () => {
    $("auth-result").innerHTML = "";
    try {
        await startOidc();
    } catch (error) {
        $("auth-result").innerHTML = problemHtml(error);
    }
};

$("show-register").onclick = () => { $("auth-result").innerHTML = ""; showAuth("register"); };
$("show-login").onclick = () => { $("auth-result").innerHTML = ""; showAuth("login"); };

$("logout").onclick = async () => {
    let message = "";
    try {
        await call("POST", "/v1/auth/logout");
    } catch (error) {
        // 401 — сесії вже немає; інакше сервер її не знищив, і вона діятиме до кінця строку
        if (error.status !== 401) message = "Вихід виконано лише в браузері: сервер не підтвердив завершення сесії.";
    }
    endSession(message);
};

/** onChange(user | null) — після входу, виходу й відновлення сесії. */
export async function startAuth(onChange) {
    onUserChange = onChange;
    try {
        const data = await finishOidc(); // Д3.2: повернення з Keycloak із кодом
        if (data) {
            startSession(data);
            $("auth-result").innerHTML = okHtml(`<b>Вхід через Keycloak.</b> ${esc(data.user.name)} · ${esc(data.user.login)}`);
            return;
        }
    } catch (error) {
        $("auth-result").innerHTML = error instanceof Problem ? problemHtml(error) : `<div class="problem-box">${esc(error.message)}</div>`;
    }
    const token = session.get(TOKEN_KEY);
    if (!token) return applyUser(null);
    setToken(token);
    try {
        const {data} = await call("GET", "/v1/me");
        applyUser(data);
    } catch (error) {
        if (error instanceof Problem && error.status === 401) return endSession();
        setToken(null); // сесію не підтверджено: запити йдуть як від гостя, токен чекає перезавантаження сторінки
        applyUser(null);
        $("auth-result").innerHTML = `${problemHtml(error)}<p class="hint">Перезавантажте сторінку, щоб відновити сесію.</p>`;
    }
}
