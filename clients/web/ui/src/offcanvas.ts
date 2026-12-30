import { h, type VNode } from "snabbdom";
import type { CoCoStore } from "@pstlab/coco";
import { OffcanvasBody, Offcanvas as OffcanvasComponent } from "@ratiosolver/flick";
import { ClassesList } from "./class";
import { DomainsList } from "./domain";
import { ObjectsList } from "./object";
import { PlannersList } from "./planner";
import { RulesList } from "./rule";

export function CoCoOffcanvas(store: CoCoStore): VNode {
  return OffcanvasComponent(
    OffcanvasBody([
      store.classes.size > 0 ? h("label", "Classes") : null,
      ClassesList(store),
      store.objects.size > 0 ? h("label", "Objects") : null,
      ObjectsList(store),
      store.rules.size > 0 ? h("label", "Rules") : null,
      RulesList(store),
      store.domains.size > 0 ? h("label", "Domains") : null,
      DomainsList(store),
      store.planners.size > 0 ? h("label", "Planners") : null,
      PlannersList(store),
    ]),
  );
}