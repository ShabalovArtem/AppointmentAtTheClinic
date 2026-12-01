// Вхід, реєстрація, вихід і відновлення сесії.
import {$, esc} from "../core/dom.js";
import {session} from "../core/storage.js";
import {call, setToken} from "./api.js";
import {okHtml, problemHtml} from "./format.js";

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

async function startSession(data) {
    setToken(data.access_token);
    session.set(TOKEN_KEY, data.access_token);
    applyUser(data.user);
}

$("login-form").onsubmit = async (event) => {
    event.preventDefault();
    const form = new FormData(event.target);
    $("auth-result").innerHTML = "";
    try {
        const {data} = await call("POST", "/v1/auth/login", {body: {login: form.get("login").trim(), password: form.get("password")}});
        event.target.reset();
        await startSession(data);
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
        await startSession(data);
        $("auth-result").innerHTML = okHtml(`<b>201 · Обліковий запис створено.</b> Вітаємо, ${esc(data.user.name)}! Тепер можна записатися до лікаря.`);
    } catch (error) {
        $("auth-result").innerHTML = problemHtml(error);
    }
};

$("show-register").onclick = () => { $("auth-result").innerHTML = ""; showAuth("register"); };
$("show-login").onclick = () => { $("auth-result").innerHTML = ""; showAuth("login"); };

$("logout").onclick = async () => {
    try { await call("POST", "/v1/auth/logout"); } catch { /* токен уже недійсний — однаково виходимо */ }
    setToken(null);
    session.set(TOKEN_KEY, null);
    $("auth-result").innerHTML = "";
    applyUser(null);
};

/** onChange(user | null) — після входу, виходу й відновлення сесії. */
export async function startAuth(onChange) {
    onUserChange = onChange;
    const token = session.get(TOKEN_KEY);
    if (!token) return applyUser(null);
    setToken(token);
    try {
        const {data} = await call("GET", "/v1/me");
        applyUser(data);
    } catch {
        setToken(null);
        session.set(TOKEN_KEY, null);
        applyUser(null);
    }
}
