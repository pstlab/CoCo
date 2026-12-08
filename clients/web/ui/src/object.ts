import { h, type VNode } from "snabbdom";
import type {
  CoCoObject as CoCoObjectModel,
  CoCoProperty,
  CoCoStore,
  ObjectHistory,
} from "@pstlab/coco";
import { flick, Header, ListGroup, Row, Table } from "@ratiosolver/flick";
import * as echarts from "echarts/core";
import { LineChart, CustomChart } from "echarts/charts";
import {
  LegendComponent,
  TooltipComponent,
  GridComponent,
  DataZoomComponent,
  AxisPointerComponent,
} from "echarts/components";
import { CanvasRenderer } from "echarts/renderers";
import type {
  CustomSeriesRenderItemAPI,
  CustomSeriesRenderItemParams,
} from "echarts";
import { CoCoClass } from "./class";
import { getEffectiveProperties, objectDisplayName, valueToString } from "./helpers";

echarts.use([
  LineChart,
  CustomChart,
  LegendComponent,
  TooltipComponent,
  GridComponent,
  DataZoomComponent,
  AxisPointerComponent,
  CanvasRenderer,
]);

const PIXELS_PER_ROW = 150;
const BOTTOM_UI_HEIGHT = 50;
const TWO_WEEKS_MS = 1000 * 60 * 60 * 24 * 14;

let rangeFrom = Date.now() - TWO_WEEKS_MS;
let rangeTo = Date.now();

interface ChartSession {
  chart?: echarts.ECharts;
  history: ObjectHistory;
  loadSeq: number;
  unsubWs?: () => void;
  resizeHandler?: () => void;
}

const activeSessions = new Map<string, ChartSession>();

function getOrCreateSession(objectId: string): ChartSession {
  let session = activeSessions.get(objectId);
  if (!session) {
    session = { history: {}, loadSeq: 0 };
    activeSessions.set(objectId, session);
  }
  return session;
}

function toDateInputValue(ms: number): string {
  return new Date(ms).toISOString().split("T")[0] ?? "";
}

function buildChartOption(
  sortedProps: [string, CoCoProperty][],
  data: ObjectHistory,
): echarts.EChartsCoreOption {
  const allTimestamps: number[] = [];
  for (const seriesData of Object.values(data)) {
    for (const d of seriesData) {
      allTimestamps.push(new Date(d.timestamp).getTime());
    }
  }

  const globalMin = allTimestamps.length ? Math.min(...allTimestamps) : undefined;
  const globalMax = allTimestamps.length ? Math.max(...allTimestamps) : Date.now();

  type ChartSeriesRow = {
    yAxis: Record<string, unknown>;
    series: Record<string, unknown> | Record<string, unknown>[];
  };

  const rows: ChartSeriesRow[] = sortedProps.flatMap(([name, prop], index): ChartSeriesRow[] => {
    switch (prop.type) {
      case "int":
      case "float":
        return [
          {
            yAxis: {
              type: "value",
              gridIndex: index,
              name,
              nameTextStyle: { align: "left" },
              min: prop.min ?? undefined,
              max: prop.max ?? undefined,
              splitLine: { show: true },
            },
            series: {
              type: "line",
              name,
              xAxisIndex: index,
              yAxisIndex: index,
              showSymbol: true,
              symbol: "circle",
              symbolSize: 5,
              data:
                data[name]?.map((d) => [new Date(d.timestamp).getTime(), d.value as number]) ?? [],
            },
          },
        ];

      case "int-array":
      case "float-array": {
        const snapshots = (data[name] ?? []).map((d) => ({
          t: new Date(d.timestamp).getTime(),
          arr: Array.isArray(d.value) ? d.value : [],
        }));
        const maxLen = snapshots.reduce((m, s) => Math.max(m, s.arr.length), 0);

        return [
          {
            yAxis: {
              type: "value",
              gridIndex: index,
              name,
              min: prop.min ?? undefined,
              max: prop.max ?? undefined,
              splitLine: { show: true },
            },
            series: Array.from({ length: maxLen }, (_, arrIdx) => ({
              type: "line",
              name: `${name}[${arrIdx}]`,
              xAxisIndex: index,
              yAxisIndex: index,
              showSymbol: true,
              symbol: "circle",
              symbolSize: 5,
              data: snapshots
                .filter((s) => typeof s.arr[arrIdx] === "number")
                .map((s) => [s.t, s.arr[arrIdx] as number]),
            })),
          },
        ];
      }

      case "bool":
      case "string":
      case "symbol":
      case "object":
      case "bool-array":
      case "string-array":
      case "symbol-array":
      case "object-array": {
        const intervals: { start: number; end: number; value: string }[] = [];
        let currentValue: string | null = null;
        let currentStart: number | null = null;

        for (const d of data[name] ?? []) {
          const ts = new Date(d.timestamp).getTime();
          const valStr = valueToString(d.value);
          if (currentValue !== null && currentStart !== null) {
            intervals.push({ start: currentStart, end: ts, value: currentValue });
          }
          currentValue = valStr;
          currentStart = ts;
        }

        if (currentValue !== null && currentStart !== null) {
          intervals.push({ start: currentStart, end: globalMax + 1, value: currentValue });
        }

        const colorMap: Record<string, string> = {};
        if (prop.type === "bool") {
          colorMap["true"] = "#22c55e";
          colorMap["false"] = "#ef4444";
        }

        const palette = [
          "#5470c6", "#91cc75", "#fac858", "#ee6666",
          "#73c0de", "#3ba272", "#fc8452", "#9a60b4", "#ea7ccc",
        ];
        const uniqueValues = [...new Set(intervals.map((d) => d.value))];
        uniqueValues.forEach((val, i) => {
          if (!colorMap[val]) colorMap[val] = palette[i % palette.length]!;
        });

        return [
          {
            yAxis: {
              type: "value",
              gridIndex: index,
              name,
              splitLine: { show: true },
            },
            series: {
              name,
              type: "custom",
              xAxisIndex: index,
              yAxisIndex: index,
              renderItem: (
                params: CustomSeriesRenderItemParams,
                api: CustomSeriesRenderItemAPI,
              ) => {
                const coordSys = params.coordSys as unknown as {
                  x: number;
                  y: number;
                  width: number;
                  height: number;
                };
                const start = api.coord([api.value(0), 0]);
                const end = api.coord([api.value(1), 0]);
                const color = api.value(3) as string;

                return {
                  type: "rect",
                  shape: {
                    x: start[0],
                    y: coordSys.y + 2,
                    width: Math.max(0, end[0] - start[0]),
                    height: coordSys.height - 4,
                    r: 2,
                  },
                  style: { fill: color },
                };
              },
              encode: { x: [0, 1], y: 2 },
              data: intervals.map((d) => [d.start, d.end, d.value, colorMap[d.value]]),
            },
          },
        ];
      }
    }
  });

  return {
    axisPointer: { link: [{ xAxisIndex: "all" }] },
    tooltip: {
      trigger: "item",
      formatter: (params: unknown) => {
        const p = (Array.isArray(params) ? params[0] : params) as
          | {
              seriesName?: string;
              name?: string;
              seriesType?: string;
              value?: unknown;
              data?: unknown;
              color?: string;
              marker?: string;
            }
          | undefined;
        if (!p) return "";

        const seriesName = p.seriesName || p.name || "Value";
        const raw = Array.isArray(p.value) ? p.value : Array.isArray(p.data) ? p.data : null;

        if (p.seriesType === "custom" && raw && raw.length >= 4) {
          const start = Number(raw[0]);
          const end = Number(raw[1]);
          const value = raw[2];
          const color = String(raw[3] || p.color || "#999999");
          const marker = `<span style="display:inline-block;margin-right:6px;border-radius:50%;width:10px;height:10px;background:${color};"></span>`;
          const fromText = Number.isFinite(start) ? new Date(start).toLocaleString() : "-";
          const toText = Number.isFinite(end) ? new Date(end).toLocaleString() : "-";
          return `${marker}${seriesName}<br/>Value: <b>${String(value)}</b><br/>From: ${fromText}<br/>To: ${toText}`;
        }

        if (p.seriesType === "line" && raw && raw.length >= 2) {
          const ts = Number(raw[0]);
          const value = raw[1];
          const timeText = Number.isFinite(ts) ? new Date(ts).toLocaleString() : "-";
          return `${p.marker ?? ""}${seriesName}<br/>Value: <b>${String(value)}</b><br/>Time: ${timeText}`;
        }

        return `${p.marker ?? ""}${seriesName}`;
      },
    },
    dataZoom: [
      { type: "slider", xAxisIndex: "all" },
      { type: "inside", xAxisIndex: "all" },
    ],
    grid: rows.map((_, i) => ({
      left: 20,
      right: 10,
      top: i * PIXELS_PER_ROW,
      height: PIXELS_PER_ROW - 40,
    })),
    xAxis: rows.map((_, i) => ({
      type: "time",
      gridIndex: i,
      min: globalMin,
      max: globalMax,
      show: i === sortedProps.length - 1,
    })),
    yAxis: rows.map((row) => row.yAxis),
    series: rows.flatMap((row) => (Array.isArray(row.series) ? row.series : [row.series])),
  };
}

async function reloadHistory(
  store: CoCoStore,
  objectId: string,
  session: ChartSession,
): Promise<void> {
  const seq = ++session.loadSeq;
  try {
    const history = await store.client.getObjectHistory(objectId, {
      from: new Date(rangeFrom),
      to: new Date(rangeTo),
    });
    if (seq !== session.loadSeq || activeSessions.get(objectId) !== session) return;
    session.history = history;
    const obj = store.objects.get(objectId);
    if (obj && session.chart) {
      const sortedProps = Array.from(
        getEffectiveProperties(store, obj.classes).dynamicProps.entries(),
      ).sort(([a], [b]) => a.localeCompare(b));
      session.chart.setOption(buildChartOption(sortedProps, session.history), true);
    }
  } catch (err) {
    console.error("Failed to load object history:", err);
  }
}

export function ObjectGroupItem(store: CoCoStore, obj: CoCoObjectModel): VNode {
  const active = flick.ctx.page_title === `Object: ${obj.id}`;
  return h(
    "button.list-group-item.list-group-item-action" + (active ? ".active.rounded" : ""),
    {
      props: { type: "button" },
      attrs: { "aria-current": active ? "true" : "false" },
      on: {
        click: () => {
          flick.ctx.current_page = () => CoCoObject(store, obj.id);
          flick.ctx.page_title = `Object: ${obj.id}`;
          flick.redraw();
        },
      },
    },
    objectDisplayName(obj),
  );
}

export function ObjectsList(store: CoCoStore): VNode {
  const objects = Array.from(store.objects.values()).sort((a, b) => {
    const aHasName = !!a.properties && "name" in a.properties;
    const bHasName = !!b.properties && "name" in b.properties;
    if (aHasName !== bHasName) return aHasName ? -1 : 1;

    if (aHasName && bHasName) {
      const byName = valueToString(a.properties!.name!).localeCompare(
        valueToString(b.properties!.name!),
      );
      if (byName !== 0) return byName;
    }

    return a.id.localeCompare(b.id);
  });

  return ListGroup(objects.map((obj) => ObjectGroupItem(store, obj)));
}

export function CoCoObject(store: CoCoStore, objectId: string): VNode {
  const obj = store.objects.get(objectId);
  if (!obj) {
    return h("div.container.mt-2", h("p.text-muted", `Object '${objectId}' not found.`));
  }

  const { dynamicProps } = getEffectiveProperties(store, obj.classes);
  const sortedProps = Array.from(dynamicProps.entries()).sort(([a], [b]) =>
    a.localeCompare(b),
  );

  const propsHeader = ["Property", "Value"];
  const propsRows = obj.properties
    ? Object.entries(obj.properties)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([name, value]) => Row([name, valueToString(value)]))
    : [];

  return h("div.container.mt-2", [
    h("div.input-group", [
      h("input.form-control", {
        attrs: { type: "text", value: obj.id, placeholder: "Object ID", disabled: true },
      }),
      h(
        "button.btn.btn-outline-secondary",
        {
          attrs: { type: "button", title: "Copy object ID to clipboard" },
          on: { click: () => void navigator.clipboard.writeText(obj.id) },
        },
        h("i.fa-solid.fa-copy"),
      ),
    ]),
    h(
      "div.mt-2",
      [...obj.classes].sort().map((className) =>
        h(
          "span.badge.bg-primary.me-1",
          {
            style: { cursor: "pointer" },
            on: {
              click: () => {
                flick.ctx.current_page = () => CoCoClass(store, className);
                flick.ctx.page_title = `Class: ${className}`;
                flick.redraw();
              },
            },
          },
          className,
        ),
      ),
    ),
    propsRows.length > 0
      ? Table(Header(propsHeader), propsRows, "Properties")
      : h("p.mt-2", "No properties."),
    sortedProps.length > 0
      ? h("div.row.g-2", [
          h("div.col-6", [
            h("div.form-floating", [
              h("input.form-control.form-control-sm", {
                attrs: {
                  type: "date",
                  id: "floatingFrom",
                  placeholder: "From",
                  max: toDateInputValue(rangeTo),
                },
                props: { value: toDateInputValue(rangeFrom) },
                on: {
                  change: (e: Event) => {
                    const target = e.target as HTMLInputElement;
                    const date = new Date(target.value);
                    rangeFrom = Number.isNaN(date.getTime())
                      ? Date.now() - TWO_WEEKS_MS
                      : date.getTime();
                    const session = activeSessions.get(objectId);
                    if (session) void reloadHistory(store, objectId, session);
                    flick.redraw();
                  },
                },
              }),
              h("label", { attrs: { for: "floatingFrom" } }, "From"),
            ]),
          ]),
          h("div.col-6", [
            h("div.form-floating", [
              h("input.form-control.form-control-sm", {
                attrs: {
                  type: "date",
                  id: "floatingTo",
                  placeholder: "To",
                  min: toDateInputValue(rangeFrom),
                  max: toDateInputValue(Date.now()),
                },
                props: { value: toDateInputValue(rangeTo) },
                on: {
                  change: (e: Event) => {
                    const target = e.target as HTMLInputElement;
                    const date = new Date(`${target.value}T23:59:59.999Z`);
                    rangeTo = Number.isNaN(date.getTime())
                      ? Date.now()
                      : Math.min(date.getTime(), Date.now());
                    const session = activeSessions.get(objectId);
                    if (session) void reloadHistory(store, objectId, session);
                    flick.redraw();
                  },
                },
              }),
              h("label", { attrs: { for: "floatingTo" } }, "To"),
            ]),
          ]),
        ])
      : null,
    sortedProps.length > 0
      ? h(
          "div.mt-2",
          {
            key: objectId,
            style: { minHeight: `${sortedProps.length * PIXELS_PER_ROW + BOTTOM_UI_HEIGHT}px` },
            hook: {
              insert: (vnode) => {
                const session = getOrCreateSession(objectId);
                session.chart = echarts.init(vnode.elm as HTMLDivElement);
                session.resizeHandler = () => session.chart?.resize();
                window.addEventListener("resize", session.resizeHandler);

                session.unsubWs = store.client.ws.on("values-updated", (ev) => {
                  if (ev.object_id !== objectId) return;
                  const ts = new Date(ev.timestamp).getTime();
                  if (ts < rangeFrom) return;
                  if (ts > rangeTo) rangeTo = ts;

                  for (const [k, value] of Object.entries(ev.values)) {
                    const arr = session.history[k] ?? [];
                    arr.push({ value, timestamp: ev.timestamp });
                    session.history[k] = arr;
                  }

                  const currentObj = store.objects.get(objectId);
                  if (currentObj && session.chart) {
                    const props = Array.from(
                      getEffectiveProperties(store, currentObj.classes).dynamicProps.entries(),
                    ).sort(([a], [b]) => a.localeCompare(b));
                    session.chart.setOption(buildChartOption(props, session.history));
                  }
                });

                void reloadHistory(store, objectId, session);
              },
              destroy: () => {
                const session = activeSessions.get(objectId);
                if (!session) return;
                if (session.resizeHandler) {
                  window.removeEventListener("resize", session.resizeHandler);
                }
                session.unsubWs?.();
                session.chart?.dispose();
                activeSessions.delete(objectId);
              },
            },
          },
          "Loading history...",
        )
      : h("p.mt-2", "No dynamic properties."),
  ]);
}