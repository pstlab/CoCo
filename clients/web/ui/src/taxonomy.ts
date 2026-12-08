import { h, type VNode } from "snabbdom";
import type { CoCoStore } from "@pstlab/coco";
import * as echarts from "echarts/core";
import { GraphChart } from "echarts/charts";
import { CanvasRenderer } from "echarts/renderers";
import { flick } from "@ratiosolver/flick";
import { CoCoClass } from "./class";
import { classesSchemaKey } from "./helpers";

echarts.use([GraphChart, CanvasRenderer]);

function buildTaxonomyOption(store: CoCoStore): echarts.EChartsCoreOption {
  const classes = Array.from(store.classes.values()).map((cls) => ({ name: cls.name }));
  const links: {
    source: string;
    target: string;
    lineStyle?: { type: "dashed" | "dotted"; dashOffset?: number };
    symbol?: [string, string];
  }[] = [];

  for (const cls of store.classes.values()) {
    for (const parent of cls.parents ?? []) {
      links.push({ source: cls.name, target: parent, symbol: ["none", "arrow"] });
    }
    for (const prop of Object.values(cls.static_properties ?? {})) {
      if (prop.type === "object" || prop.type === "object-array") {
        for (const targetClass of prop.classes) {
          links.push({
            source: cls.name,
            target: targetClass,
            lineStyle: { type: "dotted", dashOffset: 5 },
            symbol: ["none", "circle"],
          });
        }
      }
    }
    for (const prop of Object.values(cls.dynamic_properties ?? {})) {
      if (prop.type === "object" || prop.type === "object-array") {
        for (const targetClass of prop.classes) {
          links.push({
            source: cls.name,
            target: targetClass,
            lineStyle: { type: "dashed", dashOffset: 5 },
            symbol: ["none", "circle"],
          });
        }
      }
    }
  }

  return {
    series: [
      {
        type: "graph",
        layout: "force",
        draggable: true,
        data: classes,
        links,
        roam: true,
        label: { show: true, position: "right" },
        force: { repulsion: 100, edgeLength: 50, gravity: 0.1 },
      },
    ],
  };
}

let chart: echarts.ECharts | undefined;
let unsubStore: (() => void) | undefined;
let resizeHandler: (() => void) | undefined;
let lastSchemaKey = "";

export function taxonomy(store: CoCoStore): VNode {
  return h("div#taxonomy.flex-grow-1", {
    hook: {
      insert: (vnode) => {
        chart = echarts.init(vnode.elm as HTMLDivElement);
        lastSchemaKey = classesSchemaKey(store);
        chart.setOption(buildTaxonomyOption(store));

        chart.on("click", "series.graph", (params) => {
          if (params.dataType === "node") {
            const data = params.data as { name: string };
            if (store.classes.has(data.name)) {
              flick.ctx.current_page = () => CoCoClass(store, data.name);
              flick.ctx.page_title = `Class: ${data.name}`;
              flick.redraw();
            }
          }
        });

        resizeHandler = () => chart?.resize();
        window.addEventListener("resize", resizeHandler);

        unsubStore = store.subscribe(() => {
          const nextKey = classesSchemaKey(store);
          if (nextKey !== lastSchemaKey) {
            lastSchemaKey = nextKey;
            chart?.setOption(buildTaxonomyOption(store));
          }
        });
      },
      destroy: () => {
        if (resizeHandler) window.removeEventListener("resize", resizeHandler);
        unsubStore?.();
        unsubStore = undefined;
        chart?.dispose();
        chart = undefined;
      },
    },
  });
}