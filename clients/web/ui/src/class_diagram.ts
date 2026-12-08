import { h, type VNode } from "snabbdom";
import type { CoCoStore } from "@pstlab/coco";
import { flick } from "@ratiosolver/flick";
import mermaid from "mermaid";
import svgPanZoom from "svg-pan-zoom";
import { CoCoClass } from "./class";

mermaid.initialize({ startOnLoad: false, theme: "default" });

function buildMermaidText(store: CoCoStore): string {
  let text = "classDiagram\n";
  for (const cls of store.classes.values()) {
    text += `  class ${cls.name} {\n`;
    for (const [name, prop] of Object.entries(cls.static_properties ?? {})) {
      if (!prop.type.startsWith("object")) {
        const displayType = prop.type.endsWith("-array")
          ? prop.type.replace("-array", "[]")
          : prop.type;
        text += `    +${name} : ${displayType}$\n`;
      }
    }
    for (const [name, prop] of Object.entries(cls.dynamic_properties ?? {})) {
      if (!prop.type.startsWith("object")) {
        const displayType = prop.type.endsWith("-array")
          ? prop.type.replace("-array", "[]")
          : prop.type;
        text += `    +${name} : ${displayType}\n`;
      }
    }
    text += "  }\n";

    for (const parent of cls.parents ?? []) {
      text += `  ${parent} <|-- ${cls.name}\n`;
    }

    for (const [name, prop] of Object.entries(cls.static_properties ?? {})) {
      if (prop.type === "object") {
        for (const target of prop.classes) text += `  ${cls.name} --> "1" ${target} : ${name}\n`;
      } else if (prop.type === "object-array") {
        for (const target of prop.classes) text += `  ${cls.name} --> "*" ${target} : ${name}\n`;
      }
    }
    for (const [name, prop] of Object.entries(cls.dynamic_properties ?? {})) {
      if (prop.type === "object") {
        for (const target of prop.classes) text += `  ${cls.name} --> "1" ${target} : ${name}\n`;
      } else if (prop.type === "object-array") {
        for (const target of prop.classes) text += `  ${cls.name} --> "*" ${target} : ${name}\n`;
      }
    }
  }
  return text;
}

let panZoomInstance: ReturnType<typeof svgPanZoom> | null = null;
let lastRenderedText = "";
let renderSeq = 0;

function renderDiagram(
  container: HTMLElement,
  mermaidText: string,
  store: CoCoStore,
): void {
  if (mermaidText === lastRenderedText) return;
  lastRenderedText = mermaidText;
  const seq = ++renderSeq;

  panZoomInstance?.destroy();
  panZoomInstance = null;

  mermaid
    .render(`mermaid-class-diagram-svg-${seq}`, mermaidText, container)
    .then(({ svg }) => {
      if (seq !== renderSeq) return;
      container.innerHTML = svg;

      const svgElement = container.querySelector("svg");
      if (!svgElement) return;

      svgElement.style.maxWidth = "none";
      svgElement.style.width = "100%";
      svgElement.style.height = "100%";
      svgElement.style.display = "block";
      svgElement.style.flexGrow = "1";
      svgElement.style.cursor = "grab";

      const style = document.createElement("style");
      style.innerHTML = "g.node { cursor: pointer; }";
      svgElement.appendChild(style);

      let startX = 0;
      let startY = 0;
      const dragThreshold = 5;

      svgElement.addEventListener("mousedown", (event) => {
        startX = event.clientX;
        startY = event.clientY;
        svgElement.style.cursor = "grabbing";
      });

      svgElement.addEventListener("mouseup", (event) => {
        const deltaX = Math.abs(event.clientX - startX);
        const deltaY = Math.abs(event.clientY - startY);
        if (deltaX < dragThreshold && deltaY < dragThreshold) {
          const node = (event.target as Element).closest("g.node");
          if (node) {
            const match = node.id.match(/-classId-([^-]+)/);
            const className = match?.[1];
            if (className && store.classes.has(className)) {
              flick.ctx.current_page = () => CoCoClass(store, className);
              flick.ctx.page_title = `Class: ${className}`;
              flick.redraw();
            }
          }
        }
        svgElement.style.cursor = "grab";
      });

      panZoomInstance = svgPanZoom(svgElement, {
        zoomEnabled: true,
        fit: true,
        center: true,
        minZoom: 0.1,
        maxZoom: 10,
      });
    })
    .catch((err: unknown) => {
      if (seq !== renderSeq) return;
      const msg = err instanceof Error ? err.message : String(err);
      console.error("Error rendering Mermaid diagram:", err);
      container.innerHTML = `<p style="color: red;">Error rendering Mermaid diagram: ${msg}</p>`;
    });
}

export function class_diagram(store: CoCoStore): VNode {
  if (store.classes.size === 0) {
    return h("div.container.mt-3", "No classes available to display.");
  }

  const mermaidText = buildMermaidText(store);

  return h(
    "div",
    {
      attrs: { id: "mermaid-class-diagram" },
      class: { "flex-grow-1": true, "d-flex": true, "flex-column": true },
      hook: {
        insert: (vnode) => {
          lastRenderedText = "";
          renderDiagram(vnode.elm as HTMLElement, mermaidText, store);
        },
        update: (_old, vnode) => {
          renderDiagram(vnode.elm as HTMLElement, mermaidText, store);
        },
        destroy: () => {
          renderSeq += 1;
          lastRenderedText = "";
          panZoomInstance?.destroy();
          panZoomInstance = null;
        },
      },
    },
    "Generating class diagram...",
  );
}