// Клієнт звертається до обох беків через nginx; /dpc/ веде на api DPC.
// Перевизначення: localStorage "api.web" / "api.dpc" (окремий запуск DPC - http://localhost:8000).
import {local} from "./storage.js";

export const WEB_API = local.get("api.web") ?? "http://localhost:8080";
export const DPC_API = local.get("api.dpc") ?? `${WEB_API}/dpc`;
