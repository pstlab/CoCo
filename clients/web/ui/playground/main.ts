import "bootstrap/dist/css/bootstrap.min.css";
import "bootstrap/dist/js/bootstrap.bundle.min.js";
import "@fortawesome/fontawesome-free/css/all.min.css";

import { CoCoClient, CoCoStore, WebTokenStorage } from "@pstlab/coco";
import { flick } from "@ratiosolver/flick";
import { CoCoApp } from "../src/index.js";

const client = new CoCoClient({ baseUrl: import.meta.env.VITE_COCO_URL ?? "http://localhost:3000", storage: new WebTokenStorage(), });
const store = new CoCoStore(client);

flick.mount(document.getElementById("app")!, () => CoCoApp(store));

if (store.isAuthenticated) {
    void store.sync().catch(() => { });
}