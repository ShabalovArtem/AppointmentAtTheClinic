// Бек DPC. Облікові дані — токен API, окремий від сесії пацієнта.
import {DPC_API} from "../core/config.js";
import {createClient} from "../core/http.js";
import {session} from "../core/storage.js";

const TOKEN_KEY = "dpc.token";

export const API = DPC_API;
export const FINAL = new Set(["done", "rejected", "failed", "cancelled"]);

export const getToken = () => session.get(TOKEN_KEY) ?? "dev-token";
export const setToken = (value) => session.set(TOKEN_KEY, value);

export const {call} = createClient({
    base: API,
    authHeaders: () => ({Authorization: `Bearer ${getToken()}`}),
});
