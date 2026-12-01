// Адреси двох незалежних беків. Перевизначення: localStorage "api.web" / "api.dpc".
import {local} from "./storage.js";

export const WEB_API = local.get("api.web") ?? "http://localhost:8080";
export const DPC_API = local.get("api.dpc") ?? "http://localhost:8000";
