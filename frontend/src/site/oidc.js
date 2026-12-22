// Д3.2: вхід через Keycloak (OpenID Connect), Authorization Code + PKCE.
// code_verifier, state і nonce живуть у sessionStorage лише між переходом на Keycloak і поверненням.
// Код обмінює сервер (клієнт web-client конфіденційний, секрет лише там): POST /v1/auth/oidc/callback.
import {session} from "../core/storage.js";
import {call} from "./api.js";

const PENDING = "web.oidc";
const REDIRECT = `${location.origin}/`;

const b64url = (bytes) => btoa(String.fromCharCode(...new Uint8Array(bytes)))
    .replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const random = (n) => b64url(crypto.getRandomValues(new Uint8Array(n)));

/** Перехід на сторінку входу Keycloak. */
export async function startOidc() {
    const {data: cfg} = await call("GET", "/v1/auth/oidc/config");
    const verifier = random(48); // RFC 7636: 43–128 символів
    const challenge = b64url(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier)));
    const pending = {verifier, state: random(16), nonce: random(16), hash: location.hash || "#site"};
    session.set(PENDING, JSON.stringify(pending));
    const params = new URLSearchParams({
        response_type: "code", client_id: cfg.client_id, redirect_uri: REDIRECT, scope: cfg.scope,
        state: pending.state, nonce: pending.nonce, code_challenge: challenge, code_challenge_method: "S256",
    });
    location.assign(`${cfg.authorization_endpoint}?${params}`);
}

/** Після повернення з Keycloak: дані сесії, null (повернення не було) або виняток із причиною. */
export async function finishOidc() {
    const query = new URLSearchParams(location.search);
    if (!query.has("code") && !query.has("error")) return null;
    const pending = JSON.parse(session.get(PENDING) ?? "null");
    session.set(PENDING, null);
    history.replaceState(null, "", `${location.pathname}${pending?.hash ?? "#site"}`); // код не лишається в адресі
    if (query.has("error")) throw new Error(`Keycloak: ${query.get("error_description") ?? query.get("error")}`);
    if (!pending || pending.state !== query.get("state")) throw new Error("Вхід через Keycloak відхилено: state не збігається");
    const {data} = await call("POST", "/v1/auth/oidc/callback", {
        body: {code: query.get("code"), code_verifier: pending.verifier, redirect_uri: REDIRECT, nonce: pending.nonce},
    });
    return data;
}
