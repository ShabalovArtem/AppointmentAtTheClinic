/** Періодично перевіряє /health беку й показує стан у шапці; onLatency(ms) — час успішного звернення. */
export function watchHealth(pill, base, {everyMs, onLatency} = {}) {
    const label = pill.dataset.label;
    async function ping() {
        const started = performance.now();
        try {
            const reply = await fetch(base + "/health");
            onLatency?.(performance.now() - started);
            pill.className = `pill ${reply.ok ? "ok" : "bad"}`;
            pill.lastElementChild.textContent = `${label}: ${reply.status}`;
        } catch {
            pill.className = "pill bad";
            pill.lastElementChild.textContent = `${label}: недоступний`;
        }
    }
    ping();
    setInterval(ping, everyMs);
}
