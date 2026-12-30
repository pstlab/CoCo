# @pstlab/coco

TypeScript client, WebSocket event stream, and reactive store for the **[CoCo](https://github.com/pstlab/CoCo)** cognitive architecture (*Combined deduCtiOn and abduCtiOn Reasoner*).

## Features

- **Typed REST client (`CoCoClient`):** Full coverage of CoCo's HTTP API for classes, rules, planning domains, live planner snapshots, objects, dynamic property updates, and time-series history.
- **Authentication & token refresh (`AuthClient` / `HttpClient`):** JWT login, automatic bearer injection, token refresh handling, and auth-expiration notifications.
- **Real-time event stream (`CoCoWebSocket`):** Subscribes to `/ws` for live `CoCoEvent` updates (`class-created`, `rule-created`, `domain-created`, `object-created`, `class-added-to-object`, `properties-updated`, `values-updated`, `planner-updated`).
- **Reactive client store (`CoCoStore`):** Maintains synchronized in-memory maps (`classes`, `rules`, `domains`, `planners`, `objects`) with automatic snapshot hydration on login/reconnect and simple pub/sub listeners.

## Installation

```bash
npm install @pstlab/coco
```

## Quick Start

### Using `CoCoStore` (recommended for reactive apps)

```ts
import { CoCoClient, CoCoStore } from "@pstlab/coco";

const client = new CoCoClient({ baseUrl: "http://localhost:8080" });
const store = new CoCoStore(client);

const unsubscribe = store.subscribe(() => {
  console.log("Classes:", store.classes.size);
  console.log("Objects:", store.objects.size);
  console.log("Domains:", store.domains.size);
  console.log("Planners:", Array.from(store.planners.values()).map((p) => `${p.name}:${p.state}`));
});

await store.login("admin", "secret");

// Later, when tearing down:
unsubscribe();
store.dispose();
```

### Using `CoCoClient` directly

```ts
import { CoCoClient } from "@pstlab/coco";

const client = new CoCoClient({ baseUrl: "http://localhost:8080" });
await client.auth.login("admin", "secret");

// Create a planning domain (admin only)
await client.createDomain({
  name: "work_domain",
  kind: "riddle",
  content: `
    origin == 0.0;
    horizon == 30.0;
    predicate Work(int id) : Interval { end - start >= 2.0; }
  `,
  predicates: ["Work"],
});

// Query objects and time-series history
const objects = await client.getObjects(["Sensor"]);
const history = await client.getObjectHistory(objects[0].id, {
  from: new Date(Date.now() - 3600_000),
  properties: ["temperature"],
});

// Inspect live planner instances
const planners = await client.getPlanners();
if (planners.length > 0) {
  const snapshot = await client.getPlanner(planners[0].name);
  console.log(snapshot.state, snapshot.plan);
}
```

## API Overview

| Export | Description |
| :--- | :--- |
| `CoCoClient` | Entry point exposing `.http`, `.auth`, `.ws`, and typed REST methods (`getClasses`, `createClass`, `getRules`, `createRule`, `getDomains`, `createDomain`, `getPlanners`, `getPlanner`, `getObjects`, `createObject`, `setValues`, `getObjectHistory`). |
| `CoCoStore` | Stateful reactive container keeping `classes`, `rules`, `domains`, `planners`, and `objects` synchronized with REST snapshots and WebSocket events. |
| `AuthClient` | Authentication and user-management endpoints (`/auth/*`, `/users/*`). |
| `HttpClient` | Fetch wrapper with JWT storage, refresh flow, and error handling. |
| `CoCoWebSocket` | Managed WebSocket client with typed `CoCoEvent` dispatching. |

### Core Types

- **Knowledge base:** `CoCoClass`, `CoCoProperty`, `CoCoPropertyKind`, `CoCoObject`, `NewCoCoObject`, `CoCoValue`, `TimedValue`, `ObjectHistory`, `CoCoRule`
- **Planning:** `CoCoDomain`, `PlannerState`, `PlannerSummary`, `PlannerSnapshot`
- **Events & auth:** `CoCoEvent`, `Role`, `Grant`, `Scope`, `Access`, `UserInfo`, `UserStatus`, `UserUpdate`, `TokenPair`, `SessionClaims`

## Development

```bash
npm install
npm run build
```

## License

Apache-2.0