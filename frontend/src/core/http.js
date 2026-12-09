// HTTP-клієнт, спільний для обох беків: JSON, Problem Details, Idempotency-Key, спостерігачі запитів.

export class Problem extends Error {
    constructor(status, body) {
        super(body?.title ?? `HTTP ${status}`);
        this.status = status;
        this.body = body;
    }
}

export const newKey = () => crypto.randomUUID();

/** authHeaders() викликається на кожен запит: кожен бек має власні облікові дані. */
export function createClient({base, authHeaders}) {
    const observers = [];
    const notify = (info) => observers.forEach((fn) => fn(info));

    async function call(method, path, {body, idempotencyKey, headers = {}} = {}) {
        const started = performance.now();
        const auth = authHeaders();
        let reply;
        try {
            reply = await fetch(base + path, {
                method,
                headers: {
                    ...(body !== undefined ? {"Content-Type": "application/json"} : {}),
                    ...auth,
                    ...(idempotencyKey ? {"Idempotency-Key": idempotencyKey} : {}),
                    ...headers,
                },
                body: body !== undefined ? JSON.stringify(body) : undefined,
            });
        } catch (error) {
            notify({method, path, status: 0, ms: performance.now() - started, problem: {title: `немає зв'язку з ${base}`}});
            throw error;
        }

        const type = reply.headers.get("content-type") ?? "";
        const text = await reply.text(); // 204 та інші відповіді без тіла не розбираються як JSON
        const data = type.includes("json") && text ? JSON.parse(text) : text;
        const info = {
            method, path, auth, status: reply.status, ms: performance.now() - started,
            instance: reply.headers.get("x-instance"), requestId: reply.headers.get("x-request-id"),
            problem: reply.ok ? null : (typeof data === "object" ? data : {title: data}),
        };
        notify(info);
        if (!reply.ok) {
            const problem = new Problem(reply.status, info.problem);
            problem.retryAfter = Number(reply.headers.get("retry-after")) || 0;
            throw problem;
        }
        return {status: reply.status, headers: reply.headers, data};
    }

    return {
        call,
        /** fn({method, path, auth, status, instance, requestId, ms, problem}) після кожного call. */
        onCall: (fn) => observers.push(fn),
    };
}
