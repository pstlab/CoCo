import { h, type VNode } from "snabbdom";
import type { CoCoStore, PlannerSnapshot, PlannerState } from "@pstlab/coco";
import { flick, ListGroup, ListGroupItem } from "@ratiosolver/flick";
import { CoCoDomain } from "./domain";
import {
  formatAtomSignature,
  formatPlanValue,
  formatRational,
  hasTimelineVisual,
  isConsonancePlan,
  timelines,
  type ConsonancePlan,
} from "./timelines";

type PlannerTab = "timelines" | "execution" | "json";
const activeTabs = new Map<string, PlannerTab>();

export function plannerStateBadgeClass(state: PlannerState): string {
  switch (state) {
    case "idle":
      return "text-bg-secondary";
    case "reasoning":
    case "replanning":
      return "text-bg-warning";
    case "ready":
      return "text-bg-info";
    case "executing":
      return "text-bg-primary";
    case "executed":
      return "text-bg-success";
    case "inconsistent":
    case "error":
      return "text-bg-danger";
    case "aborted":
      return "text-bg-dark";
  }
}

function taskStateBadgeClass(state: string): string {
  switch (state) {
    case "pending":
      return "text-bg-secondary";
    case "executing":
      return "text-bg-primary";
    case "completed":
      return "text-bg-success";
    case "failed":
      return "text-bg-danger";
    default:
      return "text-bg-light text-dark border";
  }
}

export function PlannersList(store: CoCoStore): VNode {
  const planners = Array.from(store.planners.values()).sort((a, b) =>
    a.name.localeCompare(b.name),
  );
  return ListGroup(
    planners.map((planner) =>
      ListGroupItem(
        h("span.d-flex.justify-content-between.align-items-center.w-100", [
          h("span", planner.name),
          h(`span.badge.${plannerStateBadgeClass(planner.state)}.ms-2`, planner.state),
        ]),
        () => {
          flick.ctx.current_page = () => CoCoPlanner(store, planner.name);
          flick.ctx.page_title = `Planner: ${planner.name}`;
          flick.redraw();
        },
        flick.ctx.page_title === `Planner: ${planner.name}`,
      ),
    ),
  );
}

export function CoCoPlanner(store: CoCoStore, plannerName: string): VNode {
  const planner = store.planners.get(plannerName);
  if (!planner) {
    return h("div.container.mt-2", h("p.text-muted", `Planner '${plannerName}' not found.`));
  }

  const cPlan = isConsonancePlan(planner.plan) ? planner.plan : null;
  const canShowTimelines = cPlan !== null && hasTimelineVisual(cPlan);
  const defaultTab: PlannerTab = canShowTimelines ? "timelines" : "execution";
  const tab = activeTabs.get(planner.name) ?? defaultTab;
  const effectiveTab: PlannerTab = tab === "timelines" && !canShowTimelines ? "execution" : tab;

  const setTab = (next: PlannerTab) => {
    activeTabs.set(planner.name, next);
    flick.redraw();
  };

  const isBusy = planner.state === "reasoning" || planner.state === "replanning";

  return h("div.container-fluid.mt-2.flex-grow-1.d-flex.flex-column", [
    h("div.d-flex.flex-wrap.align-items-center.gap-2.mb-2", [
      h("h4.mb-0", planner.name),
      h(`span.badge.${plannerStateBadgeClass(planner.state)}`, [
        isBusy ? h("span.spinner-border.spinner-border-sm.me-1", { attrs: { role: "status" } }) : null,
        planner.state,
      ]),
      h("span.badge.text-bg-light.border.text-dark", planner.kind),
      planner.domain
        ? store.domains.has(planner.domain)
          ? h(
            "button.btn.btn-sm.btn-outline-secondary",
            {
              attrs: { type: "button" },
              on: {
                click: () => {
                  const dom = planner.domain!;
                  flick.ctx.current_page = () => CoCoDomain(store, dom);
                  flick.ctx.page_title = `Domain: ${dom}`;
                  flick.redraw();
                },
              },
            },
            [h("i.fa-solid.fa-file-code.me-1"), planner.domain],
          )
          : h("span.badge.text-bg-secondary", planner.domain)
        : null,
    ]),

    planner.error
      ? h("div.alert.alert-danger.py-2", { attrs: { role: "alert" } }, planner.error)
      : null,

    h("ul.nav.nav-tabs.mb-2", [
      canShowTimelines
        ? h(
          "li.nav-item",
          h(
            `button.nav-link${effectiveTab === "timelines" ? ".active" : ""}`,
            { attrs: { type: "button" }, on: { click: () => setTab("timelines") } },
            "Timelines",
          ),
        )
        : null,
      h(
        "li.nav-item",
        h(
          `button.nav-link${effectiveTab === "execution" ? ".active" : ""}`,
          { attrs: { type: "button" }, on: { click: () => setTab("execution") } },
          "Execution",
        ),
      ),
      h(
        "li.nav-item",
        h(
          `button.nav-link${effectiveTab === "json" ? ".active" : ""}`,
          { attrs: { type: "button" }, on: { click: () => setTab("json") } },
          "JSON",
        ),
      ),
    ]),

    effectiveTab === "timelines" && cPlan
      ? timelines(cPlan, `timelines-${planner.name}`)
      : effectiveTab === "execution"
        ? renderExecutionView(planner, cPlan)
        : renderJsonView(planner),
  ]);
}

function renderExecutionView(_planner: PlannerSnapshot, cPlan: ConsonancePlan | null): VNode {
  if (!cPlan) {
    return h("p.text-muted", "No plan snapshot available yet.");
  }

  const execution = cPlan.execution ?? {};
  const entries = Object.entries(execution).sort(([a], [b]) => Number(a) - Number(b));

  return h("div", [
    cPlan.plan_valid !== undefined || cPlan.replan_floor !== undefined
      ? h("div.d-flex.flex-wrap.gap-3.mb-2.small.text-muted", [
        cPlan.plan_valid !== undefined
          ? h("span", [
            "Plan valid: ",
            h(`strong.${cPlan.plan_valid ? "text-success" : "text-danger"}`, String(cPlan.plan_valid)),
          ])
          : null,
        cPlan.replan_floor !== null && cPlan.replan_floor !== undefined
          ? h("span", ["Replan floor: ", h("strong", formatRational(cPlan.replan_floor))])
          : null,
      ])
      : null,
    entries.length === 0
      ? h("p.text-muted", "No tracked tasks in this plan snapshot.")
      : h("div.table-responsive", [
        h("table.table.table-sm.table-hover.align-middle", [
          h("thead", [
            h("tr", [
              h("th", "ID"),
              h("th", "Atom"),
              h("th", "Timeline"),
              h("th", "State"),
              h("th", "Start"),
              h("th", "End"),
              h("th", "Constraints"),
            ]),
          ]),
          h(
            "tbody",
            entries.map(([id, entry]) => {
              const atom = cPlan.atoms?.[id];
              const timeline =
                atom?.env.tau !== undefined ? formatPlanValue(cPlan, atom.env.tau) : "—";
              const startVal = entry.start ?? atom?.env.start ?? atom?.env.at;
              const endVal = entry.end ?? atom?.env.end;
              return h("tr", [
                h("td.font-monospace", id),
                h("td.font-monospace", atom ? formatAtomSignature(cPlan, id) : "—"),
                h("td", timeline),
                h("td", h(`span.badge.${taskStateBadgeClass(entry.state)}`, entry.state)),
                h("td.font-monospace", formatRational(startVal)),
                h("td.font-monospace", formatRational(endVal)),
                h(
                  "td.font-monospace",
                  entry.min_start !== undefined
                    ? `start >= ${formatRational(entry.min_start)}`
                    : entry.min_end !== undefined
                      ? `end >= ${formatRational(entry.min_end)}`
                      : "—",
                ),
              ]);
            }),
          ),
        ]),
      ]),
  ]);
}

function renderJsonView(planner: PlannerSnapshot): VNode {
  if (planner.plan === undefined) {
    return h("p.text-muted", "No plan snapshot available yet.");
  }
  return h(
    "pre.p-3.rounded.flex-grow-1",
    { style: { background: "#f6f8fa", overflow: "auto", maxHeight: "70vh" } },
    h("code", JSON.stringify(planner.plan, null, 2)),
  );
}