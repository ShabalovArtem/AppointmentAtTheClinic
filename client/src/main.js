import {startRouter} from "./core/router.js";
import {startSite} from "./site/index.js";
import {startCallCenter} from "./callcenter/index.js";

startSite();
startCallCenter();
startRouter();
