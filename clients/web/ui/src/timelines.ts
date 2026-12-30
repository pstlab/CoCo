import { h, type VNode } from "snabbdom";
import * as echarts from "echarts/core";
import { CustomChart, LineChart, type CustomSeriesOption } from "echarts/charts";
import { CanvasRenderer } from "echarts/renderers";
import {
  DataZoomComponent,
  GridComponent,
  MarkLineComponent,
  TitleComponent,
  TooltipComponent,
} from "echarts/components";

echarts.use([
  CustomChart,
  LineChart,
  CanvasRenderer,
  GridComponent,
  TooltipComponent,
  DataZoomComponent,
  TitleComponent,
  MarkLineComponent,
]);

export interface JsonRational {
  num: string | number;
  den: string | number;
  inf?: { num: string | number; den: string | number };
}

export type PlanValue =
  | boolean
  | string
  | number
  | null
  | JsonRational
  | { type: "object_ref"; id: string }
  | { type: "atom_ref"; id: string }
  | { type: "bool_var"; expr: string }
  | { type: "arith_var"; expr: string }
  | { type: "enum_var"; var: string };

export interface PlanObject {
  class: string;
  name?: string;
  env: Record<string, PlanValue>;
}

export interface PlanAtom {
  predicate: string;
  fact: boolean;
  env: Record<string, PlanValue>;
}

export interface PlanExecutionEntry {
  state: "pending" | "executing" | "completed" | "failed" | string;
  start?: JsonRational;
  end?: JsonRational;
  min_start?: JsonRational;
  min_end?: JsonRational;
}

export interface StateVariableValue {
  from: JsonRational;
  to: JsonRational;
  atoms: string[];
}

export interface ReusableResourceValue {
  from: JsonRational;
  to: JsonRational;
  usage: JsonRational;
  atoms: string[];
}

export interface ConsumableResourceValue {
  from: JsonRational;
  to: JsonRational;
  start_level: JsonRational;
  end_level: JsonRational;
  atoms: string[];
}

export type PlanTimeline =
  | { type: "state_variable"; values: StateVariableValue[] }
  | { type: "reusable_resource"; capacity: JsonRational | null; values: ReusableResourceValue[] }
  | {
    type: "consumable_resource";
    capacity: JsonRational | null;
    initial_amount: JsonRational | null;
    values: ConsumableResourceValue[];
  };

export interface ConsonancePlan {
  env?: Record<string, PlanValue>;
  objects?: Record<string, PlanObject>;
  atoms?: Record<string, PlanAtom>;
  timelines?: Record<string, PlanTimeline>;
  state?: string;
  plan_valid?: boolean;
  replan_floor?: JsonRational | null;
  execution?: Record<string, PlanExecutionEntry>;
}

export function isConsonancePlan(plan: unknown): plan is ConsonancePlan {
  return (
    typeof plan === "object" &&
    plan !== null &&
    ("timelines" in plan || "atoms" in plan)
  );
}

export function isJsonRational(val: unknown): val is JsonRational {
  return typeof val === "object" && val !== null && "num" in val && "den" in val;
}

export function ratToNumber(r: JsonRational | null | undefined): number {
  if (!r) return NaN;
  const n = Number(r.num);
  const d = Number(r.den);
  if (d === 0) return n > 0 ? Infinity : n < 0 ? -Infinity : NaN;
  return n / d;
}

export function formatRational(val: unknown): string {
  if (val === null || val === undefined) return "—";
  if (typeof val === "number" || typeof val === "string") return String(val);
  if (isJsonRational(val)) {
    const n = Number(val.num);
    const d = Number(val.den);
    if (d === 0) return n > 0 ? "+∞" : n < 0 ? "-∞" : "NaN";
    const base =
      d === 1
        ? String(n)
        : Number.isFinite(n / d)
          ? `${Number((n / d).toFixed(3))}`
          : `${val.num}/${val.den}`;
    if (val.inf) {
      const infN = Number(val.inf.num);
      if (infN !== 0) return `${base}${infN > 0 ? "+" : ""}ε`;
    }
    return base;
  }
  return JSON.stringify(val);
}

export function resolveObjectName(plan: ConsonancePlan, id: string): string {
  const obj = plan.objects?.[id];
  if (!obj) return `#${id}`;
  return obj.name ?? `${obj.class}#${id}`;
}

export function formatPlanValue(plan: ConsonancePlan, val: PlanValue): string {
  if (val === null) return "null";
  if (typeof val === "boolean" || typeof val === "number" || typeof val === "string") {
    return String(val);
  }
  if (isJsonRational(val)) return formatRational(val);
  if ("type" in val) {
    switch (val.type) {
      case "object_ref":
        return resolveObjectName(plan, val.id);
      case "atom_ref":
        return `@${val.id}`;
      case "bool_var":
      case "arith_var":
        return val.expr;
      case "enum_var":
        return val.var;
    }
  }
  return JSON.stringify(val);
}

export function formatAtomSignature(plan: ConsonancePlan, atomId: string): string {
  const atom = plan.atoms?.[atomId];
  if (!atom) return `#${atomId}`;
  const args = Object.entries(atom.env)
    .filter(([k]) => k !== "start" && k !== "end" && k !== "at" && k !== "tau")
    .map(([k, v]) => `${k}: ${formatPlanValue(plan, v)}`)
    .join(", ");
  return `${atom.predicate}(${args})`;
}

function shortPredicateName(plan: ConsonancePlan, atomId: string): string {
  const pred = plan.atoms?.[atomId]?.predicate;
  if (!pred) return `#${atomId}`;
  const dot = pred.lastIndexOf(".");
  return dot >= 0 ? pred.slice(dot + 1) : pred;
}

export function hasTimelineVisual(plan: ConsonancePlan): boolean {
  if (plan.timelines && Object.keys(plan.timelines).length > 0) return true;
  if (!plan.atoms) return false;
  return Object.values(plan.atoms).some(
    (a) => isJsonRational(a.env.start) || isJsonRational(a.env.at),
  );
}

// ---- ECharts rendering ----

type RenderItem = NonNullable<CustomSeriesOption["renderItem"]>;

interface RectCoordSys {
  x: number;
  y: number;
  width: number;
  height: number;
}

type IntervalRef =
  | { type: "state_variable"; label: string; interval: StateVariableValue }
  | { type: "reusable_resource"; label: string; capacity: number; interval: ReusableResourceValue }
  | { type: "consumable_resource"; label: string; capacity: number; interval: ConsumableResourceValue }
  | { type: "task"; atomId: string; start: number; end: number; impulse: boolean };

interface IntervalDatum {
  value: [number, number, number];
  name?: string;
  itemStyle?: { color: string; borderWidth: number; borderColor: string };
}

const LEFT = 60;
const RIGHT = 30;
const TOP = 12;
const BOTTOM = 72;
const HEADER = 22;
const GAP = 18;
const BODY: Record<PlanTimeline["type"], number> = {
  state_variable: 48,
  reusable_resource: 110,
  consumable_resource: 110,
};

function escapeHtml(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function stateBarStyle(state?: string): { color: string; borderColor: string } {
  switch (state) {
    case "completed":
      return { color: "#22c55e", borderColor: "#15803d" };
    case "executing":
      return { color: "#3b82f6", borderColor: "#1d4ed8" };
    case "failed":
      return { color: "#ef4444", borderColor: "#991b1b" };
    case "pending":
      return { color: "#6366f1", borderColor: "#3730a3" };
    default:
      return { color: "#3b82f6", borderColor: "#1e3a8a" };
  }
}

function linePoints<T extends { from: JsonRational; to: JsonRational }>(
  values: T[],
  fromLevel: (v: T) => number,
  toLevel: (v: T) => number,
): Array<[number, number | null]> {
  const pts: Array<[number, number | null]> = [];
  let prevTo: number | undefined;
  for (const v of values) {
    const s = ratToNumber(v.from);
    const e = ratToNumber(v.to);
    if (!Number.isFinite(s) || !Number.isFinite(e)) continue;
    if (prevTo !== undefined && s > prevTo) pts.push([prevTo, null]);
    pts.push([s, fromLevel(v)], [e, toLevel(v)]);
    prevTo = e;
  }
  return pts;
}

function makeIntervalRect(
  params: Parameters<RenderItem>[0],
  api: Parameters<RenderItem>[1],
  fullHeight: boolean,
) {
  const cs = params.coordSys as unknown as RectCoordSys;
  const s = api.coord([api.value(1), api.value(0)]);
  const e = api.coord([api.value(2), api.value(0)]);
  const rowSize = api.size ? (api.size([0, 1]) as number[])[1] : 28;
  const height = fullHeight ? cs.height : Math.max(14, rowSize * 0.65);
  return echarts.graphic.clipRectByRect(
    {
      x: s[0],
      y: fullHeight ? cs.y : s[1] - height / 2,
      width: Math.max(e[0] - s[0], 4),
      height,
    },
    { x: cs.x, y: cs.y, width: cs.width, height: cs.height },
  );
}

interface BarSpec {
  label: string;
  fill: string;
  stroke: string;
}

function makeRenderBar(bars: BarSpec[]): RenderItem {
  return (params, api) => {
    const shape = makeIntervalRect(params, api, false);
    if (!shape) return null;
    const bar = bars[params.dataIndex];
    const text = bar?.label ?? "";
    const showText = text.length > 0 && shape.width >= 36;
    return {
      type: "rect",
      transition: ["shape"],
      shape: { ...shape, r: 3 },
      style: {
        fill: bar?.fill ?? "#3b82f6",
        stroke: bar?.stroke ?? "#1e3a8a",
        lineWidth: 1,
      },
      ...(showText
        ? {
          textContent: {
            type: "text" as const,
            style: {
              text,
              fill: "#ffffff",
              fontSize: 11,
              fontWeight: 500,
              overflow: "truncate" as const,
              width: Math.max(0, shape.width - 8),
            },
          },
          textConfig: { position: "inside" as const },
        }
        : {}),
    };
  };
}

const renderHit: RenderItem = (params, api) => {
  const shape = makeIntervalRect(params, api, true);
  if (!shape) return null;
  return {
    type: "rect",
    shape,
    style: { fill: "rgba(0,0,0,0)" },
    emphasis: { style: { fill: "rgba(100,116,139,0.18)" } },
  };
};

function buildChart(plan: ConsonancePlan): { option: echarts.EChartsCoreOption; height: number } {
  const timelines = Object.entries(plan.timelines ?? {});
  const atoms = Object.entries(plan.atoms ?? {});
  const execution = plan.execution ?? {};

  const standaloneTasks: Array<{ atomId: string; start: number; end: number; impulse: boolean }> = [];
  if (timelines.length === 0) {
    for (const [atomId, atom] of atoms) {
      if (isJsonRational(atom.env.start) && isJsonRational(atom.env.end)) {
        const s = ratToNumber(atom.env.start);
        const e = ratToNumber(atom.env.end);
        if (Number.isFinite(s) && Number.isFinite(e)) {
          standaloneTasks.push({ atomId, start: s, end: e, impulse: false });
        }
      } else if (isJsonRational(atom.env.at)) {
        const t = ratToNumber(atom.env.at);
        if (Number.isFinite(t)) {
          standaloneTasks.push({ atomId, start: t, end: t, impulse: true });
        }
      }
    }
    standaloneTasks.sort((a, b) => a.start - b.start || Number(a.atomId) - Number(b.atomId));
  }

  const totalGrids = timelines.length + (standaloneTasks.length > 0 ? 1 : 0);
  if (totalGrids === 0) {
    return { option: {}, height: 180 };
  }

  let xMin = Infinity;
  let xMax = -Infinity;
  const include = (v: number) => {
    if (Number.isFinite(v)) {
      xMin = Math.min(xMin, v);
      xMax = Math.max(xMax, v);
    }
  };

  if (plan.env) {
    if (isJsonRational(plan.env.origin)) include(ratToNumber(plan.env.origin));
    if (isJsonRational(plan.env.horizon)) include(ratToNumber(plan.env.horizon));
  }
  for (const [, tl] of timelines) {
    for (const v of tl.values) {
      include(ratToNumber(v.from));
      include(ratToNumber(v.to));
    }
  }
  for (const t of standaloneTasks) {
    include(t.start);
    include(t.end);
  }
  const replanFloor = ratToNumber(plan.replan_floor);
  if (Number.isFinite(replanFloor)) include(replanFloor);

  if (!(xMin < xMax)) {
    xMin = Number.isFinite(xMin) ? xMin : 0;
    xMax = xMin + 1;
  }

  const titles: unknown[] = [];
  const grids: unknown[] = [];
  const xAxes: unknown[] = [];
  const yAxes: unknown[] = [];
  const series: unknown[] = [];
  const refs: Array<IntervalRef[] | undefined> = [];

  const addSeries = (s: Record<string, unknown>, list?: IntervalRef[]) => {
    if (list) refs[series.length] = list;
    series.push(s);
  };

  const floorMarkItem = Number.isFinite(replanFloor)
    ? {
      xAxis: replanFloor,
      lineStyle: { color: "#dc2626", type: "dashed", width: 1.5 },
      label: {
        formatter: `now = ${formatRational(plan.replan_floor)}`,
        position: "insideEndTop",
        fontSize: 10,
        color: "#dc2626",
      },
    }
    : null;

  const floorMarkLine = floorMarkItem
    ? { silent: true, symbol: "none", data: [floorMarkItem] }
    : undefined;

  const resourceMarkLine = (capacity: number) => {
    const data: unknown[] = [];
    if (Number.isFinite(capacity)) {
      data.push({
        yAxis: capacity,
        lineStyle: { color: "#ef4444", type: "dashed", width: 1 },
        label: {
          formatter: `capacity ${capacity}`,
          position: "insideEndTop",
          fontSize: 10,
          color: "#ef4444",
        },
      });
    }
    if (floorMarkItem) data.push(floorMarkItem);
    return data.length > 0 ? { silent: true, symbol: "none", data } : undefined;
  };

  const formatAtomsHtml = (ids: string[]): string => {
    if (ids.length === 0) return "";
    const lines = ids.map((id) => {
      const st = execution[id]?.state;
      const badge = st ? ` [${st}]` : "";
      return `&nbsp;&nbsp;${escapeHtml(formatAtomSignature(plan, id))}${escapeHtml(badge)}`;
    });
    return `<br/>Atoms:<br/>${lines.join("<br/>")}`;
  };

  const formatTooltip = (raw: unknown): string => {
    const p = raw as { seriesIndex?: number; dataIndex?: number };
    const ref =
      typeof p.seriesIndex === "number" && typeof p.dataIndex === "number"
        ? refs[p.seriesIndex]?.[p.dataIndex]
        : undefined;
    if (!ref) return "";

    if (ref.type === "task") {
      const st = execution[ref.atomId]?.state ?? "pending";
      const timing = ref.impulse
        ? `At: ${ref.start}`
        : `Start: ${ref.start}<br/>End: ${ref.end}<br/>Duration: ${Number((ref.end - ref.start).toFixed(3))}`;
      return `<strong>${escapeHtml(formatAtomSignature(plan, ref.atomId))}</strong><br/>ID: ${escapeHtml(ref.atomId)} &middot; State: ${escapeHtml(st)}<br/>${timing}`;
    }

    const from = ratToNumber(ref.interval.from);
    const to = ratToNumber(ref.interval.to);
    const dur = Number.isFinite(to - from) ? Number((to - from).toFixed(3)) : "∞";
    const common = `From: ${formatRational(ref.interval.from)}<br/>To: ${formatRational(ref.interval.to)}<br/>Duration: ${dur}`;

    switch (ref.type) {
      case "state_variable": {
        const n = ref.interval.atoms.length;
        const title = n === 1 ? "Active" : `Conflict (${n} atoms)`;
        return `<strong>${escapeHtml(ref.label)}</strong> &mdash; ${title}<br/>${common}${formatAtomsHtml(ref.interval.atoms)}`;
      }
      case "reusable_resource": {
        const usage = ratToNumber(ref.interval.usage);
        const capText = Number.isFinite(ref.capacity) ? ` / ${ref.capacity}` : "";
        const pct =
          Number.isFinite(ref.capacity) && ref.capacity > 0
            ? ` (${((usage / ref.capacity) * 100).toFixed(1)}%)`
            : "";
        const overload =
          Number.isFinite(ref.capacity) && usage > ref.capacity
            ? '<br/><strong style="color:#ef4444">Over capacity</strong>'
            : "";
        return `<strong>${escapeHtml(ref.label)}</strong><br/>${common}<br/>Usage: ${formatRational(ref.interval.usage)}${capText}${pct}${overload}${formatAtomsHtml(ref.interval.atoms)}`;
      }
      case "consumable_resource": {
        const startLvl = ratToNumber(ref.interval.start_level);
        const endLvl = ratToNumber(ref.interval.end_level);
        const delta = endLvl - startLvl;
        const violated =
          Math.min(startLvl, endLvl) < 0 ||
          (Number.isFinite(ref.capacity) && Math.max(startLvl, endLvl) > ref.capacity);
        const warn = violated ? '<br/><strong style="color:#ef4444">Out of bounds</strong>' : "";
        const capLine = Number.isFinite(ref.capacity) ? `<br/>Capacity: ${ref.capacity}` : "";
        return `<strong>${escapeHtml(ref.label)}</strong><br/>${common}<br/>Level: ${formatRational(ref.interval.start_level)} &rarr; ${formatRational(ref.interval.end_level)} (${delta >= 0 ? "+" : ""}${Number(delta.toFixed(3))})${capLine}${warn}${formatAtomsHtml(ref.interval.atoms)}`;
      }
    }
  };

  let top = TOP;
  let gi = 0;

  for (const [objId, timeline] of timelines) {
    const label = resolveObjectName(plan, objId);
    const body = BODY[timeline.type];

    titles.push({ text: label, left: LEFT, top, textStyle: { fontSize: 12, fontWeight: "bold" } });
    top += HEADER;
    grids.push({ left: LEFT, right: RIGHT, top, height: body });
    top += body + GAP;

    xAxes.push({
      type: "value",
      gridIndex: gi,
      min: xMin,
      max: xMax,
      axisLabel: { show: gi === totalGrids - 1 },
      splitLine: { show: true, lineStyle: { opacity: 0.25 } },
    });

    switch (timeline.type) {
      case "state_variable": {
        yAxes.push({ type: "category", gridIndex: gi, data: [label], show: false });
        const list: IntervalRef[] = [];
        const data: IntervalDatum[] = [];
        const bars: BarSpec[] = [];
        for (const interval of timeline.values) {
          const s = ratToNumber(interval.from);
          const e = ratToNumber(interval.to);
          if (!Number.isFinite(s) || !Number.isFinite(e)) continue;
          const n = interval.atoms.length;
          const colors = n === 0 ? { color: "#d1d5db", borderColor: "#9ca3af" } : n === 1 ? stateBarStyle(execution[interval.atoms[0]]?.state) : { color: "#ef4444", borderColor: "#991b1b" };
          list.push({ type: "state_variable", label, interval });
          bars.push({
            label: n === 1 ? shortPredicateName(plan, interval.atoms[0]) : n > 1 ? `Conflict (${n})` : "",
            fill: colors.color,
            stroke: colors.borderColor,
          });
          data.push({ value: [0, s, e] });
        }
        addSeries(
          {
            type: "custom",
            xAxisIndex: gi,
            yAxisIndex: gi,
            renderItem: makeRenderBar(bars),
            encode: { x: [1, 2], y: 0 },
            markLine: floorMarkLine,
            data,
          },
          list,
        );
        break;
      }
      case "reusable_resource": {
        const capacity = ratToNumber(timeline.capacity);
        yAxes.push({
          type: "value",
          gridIndex: gi,
          splitNumber: 2,
          axisLabel: { fontSize: 10 },
          min: (v: { min: number }) => Math.min(0, v.min),
          max: (v: { max: number }) => (Number.isFinite(capacity) ? Math.max(capacity, v.max) : v.max),
        });
        addSeries({
          type: "line",
          xAxisIndex: gi,
          yAxisIndex: gi,
          silent: true,
          showSymbol: false,
          lineStyle: { width: 2, color: "#10b981" },
          itemStyle: { color: "#10b981" },
          areaStyle: { color: "#10b981", opacity: 0.15 },
          data: linePoints(
            timeline.values,
            (v) => ratToNumber(v.usage),
            (v) => ratToNumber(v.usage),
          ),
          markLine: resourceMarkLine(capacity),
        });
        const list: IntervalRef[] = [];
        const data: IntervalDatum[] = [];
        for (const interval of timeline.values) {
          const s = ratToNumber(interval.from);
          const e = ratToNumber(interval.to);
          if (!Number.isFinite(s) || !Number.isFinite(e)) continue;
          list.push({ type: "reusable_resource", label, capacity, interval });
          data.push({ value: [0, s, e] });
        }
        addSeries(
          {
            type: "custom",
            xAxisIndex: gi,
            yAxisIndex: gi,
            renderItem: renderHit,
            encode: { x: [1, 2], y: 0 },
            data,
          },
          list,
        );
        break;
      }
      case "consumable_resource": {
        const capacity = ratToNumber(timeline.capacity);
        const initAmt = ratToNumber(timeline.initial_amount);
        yAxes.push({
          type: "value",
          gridIndex: gi,
          splitNumber: 2,
          axisLabel: { fontSize: 10 },
          min: (v: { min: number }) => Math.min(0, v.min),
          max: (v: { max: number }) => (Number.isFinite(capacity) ? Math.max(capacity, v.max) : v.max),
        });
        const pts =
          timeline.values.length > 0
            ? linePoints(
              timeline.values,
              (v) => ratToNumber(v.start_level),
              (v) => ratToNumber(v.end_level),
            )
            : Number.isFinite(initAmt)
              ? ([
                [xMin, initAmt],
                [xMax, initAmt],
              ] as Array<[number, number | null]>)
              : [];
        addSeries({
          type: "line",
          xAxisIndex: gi,
          yAxisIndex: gi,
          silent: true,
          showSymbol: false,
          lineStyle: { width: 2, color: "#f59e0b" },
          itemStyle: { color: "#f59e0b" },
          areaStyle: { color: "#f59e0b", opacity: 0.15 },
          data: pts,
          markLine: resourceMarkLine(capacity),
        });
        const list: IntervalRef[] = [];
        const data: IntervalDatum[] = [];
        for (const interval of timeline.values) {
          const s = ratToNumber(interval.from);
          const e = ratToNumber(interval.to);
          if (!Number.isFinite(s) || !Number.isFinite(e)) continue;
          list.push({ type: "consumable_resource", label, capacity, interval });
          data.push({ value: [0, s, e] });
        }
        addSeries(
          {
            type: "custom",
            xAxisIndex: gi,
            yAxisIndex: gi,
            renderItem: renderHit,
            encode: { x: [1, 2], y: 0 },
            data,
          },
          list,
        );
        break;
      }
    }

    gi++;
  }

  // Fallback Gantt track for standalone timed atoms when the domain defines no timelines.
  if (standaloneTasks.length > 0) {
    const laneEnds: number[] = [];
    const list: IntervalRef[] = [];
    const data: IntervalDatum[] = [];
    const bars: BarSpec[] = [];

    for (const task of standaloneTasks) {
      let lane = laneEnds.findIndex((end) => end <= task.start);
      if (lane === -1) {
        lane = laneEnds.length;
        laneEnds.push(task.end);
      } else {
        laneEnds[lane] = task.end;
      }
      const colors = stateBarStyle(execution[task.atomId]?.state);
      list.push({ type: "task", ...task });
      bars.push({
        label: shortPredicateName(plan, task.atomId),
        fill: colors.color,
        stroke: colors.borderColor,
      });
      data.push({ value: [lane, task.start, task.end] });
    }

    const body = Math.max(48, laneEnds.length * 32);
    titles.push({ text: "Tasks", left: LEFT, top, textStyle: { fontSize: 12, fontWeight: "bold" } });
    top += HEADER;
    grids.push({ left: LEFT, right: RIGHT, top, height: body });
    top += body + GAP;

    xAxes.push({
      type: "value",
      gridIndex: gi,
      min: xMin,
      max: xMax,
      axisLabel: { show: true },
      splitLine: { show: true, lineStyle: { opacity: 0.25 } },
    });
    yAxes.push({
      type: "category",
      gridIndex: gi,
      inverse: true,
      data: laneEnds.map((_, i) => String(i)),
      show: false,
    });

    addSeries(
      {
        type: "custom",
        xAxisIndex: gi,
        yAxisIndex: gi,
        renderItem: makeRenderBar(bars),
        encode: { x: [1, 2], y: 0 },
        markLine: floorMarkLine,
        data,
      },
      list,
    );
  }

  const allX = xAxes.map((_, i) => i);
  return {
    height: Math.max(200, top + BOTTOM),
    option: {
      animation: false,
      tooltip: { trigger: "item", formatter: formatTooltip },
      title: titles,
      grid: grids,
      xAxis: xAxes,
      yAxis: yAxes,
      dataZoom: [
        { type: "slider", xAxisIndex: allX, filterMode: "none", showDataShadow: false, bottom: 20 },
        { type: "inside", xAxisIndex: allX, filterMode: "none" },
      ],
      series,
    },
  };
}

interface ChartController {
  chart: echarts.ECharts;
  onResize: () => void;
}

const controllers = new WeakMap<HTMLElement, ChartController>();

function applyPlan(elm: HTMLElement, plan: ConsonancePlan): void {
  const ctrl = controllers.get(elm);
  if (!ctrl) return;
  const { option, height } = buildChart(plan);
  elm.style.height = `${height}px`;
  ctrl.chart.resize();
  ctrl.chart.setOption(option, { notMerge: true });
}

export function timelines(plan: ConsonancePlan, key = "timelines"): VNode {
  return h(
    "div.flex-grow-1",
    {
      key,
      style: { width: "100%", overflowY: "auto", minHeight: "200px" },
    },
    [
      h("div", {
        style: { width: "100%", height: "200px" },
        hook: {
          insert: (vnode) => {
            const elm = vnode.elm as HTMLElement;
            const chart = echarts.init(elm);
            const onResize = () => chart.resize();
            window.addEventListener("resize", onResize);
            controllers.set(elm, { chart, onResize });
            applyPlan(elm, plan);
          },
          update: (_oldVnode, vnode) => {
            applyPlan(vnode.elm as HTMLElement, plan);
          },
          destroy: (vnode) => {
            const elm = vnode.elm as HTMLElement;
            const ctrl = controllers.get(elm);
            if (!ctrl) return;
            window.removeEventListener("resize", ctrl.onResize);
            ctrl.chart.dispose();
            controllers.delete(elm);
          },
        },
      }),
    ],
  );
}