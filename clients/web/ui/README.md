# @pstlab/coco-ui

UI components for the **[CoCo](https://github.com/pstlab/CoCo)** cognitive architecture, built with **[Flick](https://github.com/ratioSolver/flick)** (`@ratiosolver/flick`), **Snabbdom**, **Bootstrap 5**, **ECharts**, and **Mermaid**.

## Features

- **Complete application shell (`CoCoApp`):** Navbar, offcanvas navigation drawer (`CoCoOffcanvas`), authentication controls (`UserButton`), and admin user management (`UsersPage`).
- **Ontology & knowledge base views:**
  - Interactive class taxonomy (`taxonomy`) and zoomable Mermaid UML class diagram (`class_diagram`).
  - Class and object detail views (`CoCoClass`, `CoCoObject`) with inherited static/dynamic properties and live values.
  - Syntax-highlighted CLIPS rules viewer (`CoCoRule`) with support for CoCo built-in and planner UDFs.
- **Planning & execution monitoring:**
  - Syntax-highlighted planning domains viewer (`CoCoDomain`) supporting **RiDDLe** and **PDDL**, plus dispatched predicate badges.
  - Live planner monitor (`CoCoPlanner`, `PlannersList`) with real-time state badges updated over WebSocket and three views:
    - **Timelines (`timelines`):** ECharts multi-grid visualizer for Consonance `state_variable`, `reusable_resource`, and `consumable_resource` timelines (with automatic Gantt fallback for standalone timed atoms), execution state coloring (`pending`, `executing`, `completed`, `failed`), capacity lines, and `replan_floor` marker.
    - **Execution:** Tabular view of tracked atoms, timelines (`tau`), actual/planned bounds, and delay constraints.
    - **JSON:** Raw plan snapshot inspector.

## Installation

```bash
npm install @pstlab/coco-ui @pstlab/coco @ratiosolver/flick bootstrap snabbdom
```

Include Bootstrap and Font Awesome stylesheets in your application entry point.

## Quick Start

```ts
import "bootstrap/dist/css/bootstrap.min.css";
import "bootstrap/dist/js/bootstrap.bundle.min.js";
import "@fortawesome/fontawesome-free/css/all.min.css";

import { CoCoClient, CoCoStore } from "@pstlab/coco";
import { flick } from "@ratiosolver/flick";
import { CoCoApp } from "@pstlab/coco-ui";

const client = new CoCoClient({ baseUrl: "http://localhost:8080" });
const store = new CoCoStore(client);

flick.mount(document.getElementById("app")!, () => CoCoApp(store));
void store.sync();
```

You can also embed individual views (such as the ECharts timeline visualizer) standalone:

```ts
import { timelines, type ConsonancePlan } from "@pstlab/coco-ui";

const vnode = timelines(snapshot.plan as ConsonancePlan, `timelines-${snapshot.name}`);
```

## Exported Components & Helpers

| Export | Description |
| :--- | :--- |
| `CoCoApp`, `CoCoOffcanvas` | Full app layout and offcanvas sidebar listing Classes, Objects, Rules, Domains, and Planners. |
| `ClassesList`, `CoCoClass`, `ObjectRow` | Class list and class schema/instances views. |
| `ObjectsList`, `CoCoObject`, `ObjectGroupItem` | Object list and instance property/value inspection. |
| `RulesList`, `CoCoRule` | CLIPS rules list and highlighted code viewer. |
| `DomainsList`, `CoCoDomain` | Planning domains list and highlighted RiDDLe/PDDL viewer. |
| `PlannersList`, `CoCoPlanner`, `plannerStateBadgeClass` | Live planner list, status badges, and tabbed Timelines/Execution/JSON inspector. |
| `timelines` | Standalone ECharts timeline visualizer for `ConsonancePlan` JSON snapshots. |
| `taxonomy`, `class_diagram` | Interactive class hierarchy and zoomable Mermaid class diagram. |
| `UsersPage`, `UserButton` | Authentication modal/menu and admin user/grant management page. |
| `getClassInstances`, `getEffectiveProperties`, `objectDisplayName`, `resolveHierarchy`, `valueToString` | Schema and object display helpers operating on `CoCoStore`. |

## Peer Dependencies

- `@ratiosolver/flick` (`^0.2.12`)
- `bootstrap` (`^5.3.8`)
- `snabbdom` (`^3.6.4`)

## Development

```bash
npm install
npm run typecheck
npm run build

# Run the interactive Vite playground
npm run dev
```

## License

Apache-2.0