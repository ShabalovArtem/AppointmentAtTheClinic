// Бек Web через nginx. Користувач — токен входу пацієнта або реєстратора.
import {WEB_API} from "../core/config.js";
import {createClient, Problem} from "../core/http.js";

export const API = WEB_API;

let token = null;
export const setToken = (value) => { token = value; };

const authHeaders = () => (token ? {Authorization: `Bearer ${token}`} : {});
/** Чи запит надіслано з поточним токеном, а не з токеном попередньої сесії. */
export const isCurrentAuth = (auth) => auth?.Authorization === authHeaders().Authorization;

export const {call, onCall} = createClient({
    base: API,
    authHeaders,
});

// О2.4: повторні спроби з тим самим ключем

/** Результат змінювального запиту встановити не вдалося: він міг виконатися або ні. */
export class UnknownOutcome extends Error {
    constructor(key, attempts, last) {
        super("Результат невідомий");
        this.key = key;
        this.attempts = attempts;
        this.last = last;
    }
}

/** Чи варто повторити: обрив/немає відповіді, перевантаження чи збій шлюзу, ліміт частоти,
 *  або той самий ключ ще обробляється. Відповіді за предметним правилом (404, 409, 422) — остаточні. */
const retryable = (error) =>
    !(error instanceof Problem)
    || [429, 502, 503, 504].includes(error.status)
    || (error.status === 409 && String(error.body?.type ?? "").endsWith("idempotency-key-in-progress"));

export const RETRY = {maxAttempts: 5, budgetMs: 15_000, baseMs: 300, capMs: 4_000};

/**
 * Змінювальний запит із повторами (О2.4). У всіх спробах — ТОЙ САМИЙ Idempotency-Key, тож сервер
 * виконає зміну щонайбільше один раз. Пауза — експоненційна з повним розсіюванням (full jitter):
 * random(0, min(cap, base·2^(n−1))), але не менша за Retry-After. Обмежено кількість спроб і загальний час.
 */
export async function callWithRetry(method, path, {body, idempotencyKey, onRetry, policy = RETRY} = {}) {
    const started = Date.now();
    for (let attempt = 1; ; attempt += 1) {
        try {
            const reply = await call(method, path, {body, idempotencyKey});
            return {...reply, attempts: attempt};
        } catch (error) {
            if (!retryable(error)) {
                error.attempts = attempt;
                throw error;
            }
            const backoff = Math.random() * Math.min(policy.capMs, policy.baseMs * 2 ** (attempt - 1));
            const delay = Math.max(backoff, (error.retryAfter ?? 0) * 1000);
            if (attempt >= policy.maxAttempts || Date.now() - started + delay > policy.budgetMs) {
                throw new UnknownOutcome(idempotencyKey, attempt, error);
            }
            onRetry?.({attempt, delay, status: error instanceof Problem ? error.status : 0});
            await new Promise((resolve) => setTimeout(resolve, delay));
        }
    }
}
