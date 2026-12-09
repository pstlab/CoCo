import "bootstrap/dist/css/bootstrap.min.css";
import "bootstrap/dist/js/bootstrap.bundle.min.js";
import "@fortawesome/fontawesome-free/css/all.min.css";

import { CoCoClient, CoCoStore, WebTokenStorage } from "@pstlab/coco";
import { flick } from "@ratiosolver/flick";
import { CoCoApp } from "../src/index.js";

const baseUrl = import.meta.env.VITE_COCO_URL ?? (import.meta.env.DEV ? "/coco" : new URL(".", window.location.href).href);

const client = new CoCoClient({
  baseUrl,
  storage: new WebTokenStorage(),
});
const store = new CoCoStore(client);

flick.mount(() => CoCoApp(store), "app");

if (store.isAuthenticated) {
  void store.sync().catch(() => { });
}