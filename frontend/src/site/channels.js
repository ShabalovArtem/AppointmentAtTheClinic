// Канали сповіщень з одним інтерфейсом: WebSocket (О5.4) і Server-Sent Events (Д5.3).
//   open(url, {onFrame, onClose}) -> {isOpen(), close(code, reason)}
// onFrame отримує кадри однакової форми {type, ...}; onClose - {code, reason} рівно один раз.

export function openWebSocket(url, {onFrame, onClose}) {
    const socket = new WebSocket(url.replace(/^http/, "ws"));
    socket.onmessage = (event) => {
        let frame;
        try { frame = JSON.parse(event.data); } catch { return; }
        if (frame.type === "ping") socket.send(JSON.stringify({type: "pong"}));
        onFrame(frame);
    };
    socket.onclose = onClose;
    return {
        isOpen: () => socket.readyState === WebSocket.OPEN,
        close: (code, reason) => socket.close(code, reason),
    };
}

/** EventSource сам повторив би адресу з погашеним квитком, тому після розриву його закрито: новий квиток бере клієнт. */
export function openSse(url, {onFrame, onClose}) {
    const source = new EventSource(url);
    let closed = false;
    const end = (code, reason) => {
        if (closed) return;
        closed = true;
        source.close();
        onClose({code, reason});
    };
    for (const type of ["ready", "notification", "ping", "stale-cursor"]) {
        source.addEventListener(type, (event) => onFrame({...JSON.parse(event.data), type}));
    }
    source.addEventListener("close", (event) => {
        const {code, reason} = JSON.parse(event.data);
        end(code, reason);
    });
    source.onerror = () => end(1006, "");
    return {isOpen: () => source.readyState === EventSource.OPEN, close: end};
}
