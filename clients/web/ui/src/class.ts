import { h, type VNode } from "snabbdom";
import type { CoCoObject as CoCoObjectModel, CoCoStore } from "@pstlab/coco";
import { flick, Header, ListGroup, ListGroupItem, Row, Table } from "@ratiosolver/flick";
import { getClassInstances, getEffectiveProperties, valueToString } from "./helpers";
import { CoCoObject } from "./object";

export function ClassesList(store: CoCoStore): VNode {
  const classes = Array.from(store.classes.values()).sort((a, b) =>
    a.name.localeCompare(b.name),
  );
  return ListGroup(
    classes.map((cls) =>
      ListGroupItem(
        cls.name,
        () => {
          flick.ctx.current_page = () => CoCoClass(store, cls.name);
          flick.ctx.page_title = `Class: ${cls.name}`;
          flick.redraw();
        },
        flick.ctx.page_title === `Class: ${cls.name}`,
      ),
    ),
  );
}

function PropertyHeader(): VNode {
  return h("tr", [
    h("th", "Name"),
    h("th", { style: { width: "6rem", minWidth: "6rem" } }, "Type"),
    h("th", { style: { width: "2.5rem", minWidth: "2.5rem" } }, "Info"),
  ]);
}

export function ObjectRow(
  store: CoCoStore,
  staticKeys: string[],
  dynamicKeys: string[],
  obj: CoCoObjectModel,
): VNode {
  const cells = [obj.id];
  for (const prop of staticKeys) {
    const val = obj.properties?.[prop];
    cells.push(val !== undefined ? valueToString(val) : "");
  }
  for (const prop of dynamicKeys) {
    const timed = obj.values?.[prop];
    cells.push(timed !== undefined ? valueToString(timed.value) : "");
  }

  return h(
    "tr",
    {
      style: { cursor: "pointer" },
      on: {
        click: () => {
          flick.ctx.current_page = () => CoCoObject(store, obj.id);
          flick.ctx.page_title = `Object: ${obj.id}`;
          flick.redraw();
        },
      },
    },
    cells.map((cell) => h("td", cell)),
  );
}

export function CoCoClass(store: CoCoStore, className: string): VNode {
  const cls = store.classes.get(className);
  if (!cls) {
    return h("div.container.mt-2", h("p.text-muted", `Class '${className}' not found.`));
  }

  const parents = [...(cls.parents ?? [])].sort();
  const { staticProps, dynamicProps } = getEffectiveProperties(store, [cls.name]);

  const descriptionCell = (description?: string): string | VNode => {
    const text = description?.trim();
    if (!text) return "";
    return h("span", { attrs: { title: text } }, h("i.fa-solid.fa-circle-info"));
  };

  const staticEntries = Array.from(staticProps.entries()).sort(([a], [b]) =>
    a.localeCompare(b),
  );
  const dynamicEntries = Array.from(dynamicProps.entries()).sort(([a], [b]) =>
    a.localeCompare(b),
  );

  const staticRows = staticEntries.map(([name, prop]) =>
    Row([name, prop.type, descriptionCell(prop.description)]),
  );
  const dynamicRows = dynamicEntries.map(([name, prop]) =>
    Row([name, prop.type, descriptionCell(prop.description)]),
  );

  const staticKeys = staticEntries.map(([name]) => name);
  const dynamicKeys = dynamicEntries.map(([name]) => name);
  const header = ["ID", ...staticKeys, ...dynamicKeys];
  const instances = getClassInstances(store, cls.name).sort((a, b) =>
    a.id.localeCompare(b.id),
  );
  const rows = instances.map((obj) => ObjectRow(store, staticKeys, dynamicKeys, obj));

  return h("div.container.mt-2", [
    h("div.input-group", [
      h("input.form-control", {
        attrs: { type: "text", value: cls.name, placeholder: "Class name", disabled: true },
      }),
      h(
        "button.btn.btn-outline-secondary",
        {
          attrs: { type: "button", title: "Copy class name to clipboard" },
          on: { click: () => void navigator.clipboard.writeText(cls.name) },
        },
        h("i.fa-solid.fa-copy"),
      ),
    ]),
    cls.description ? h("p.text-body-secondary.mt-2.mb-0", cls.description) : null,
    parents.length > 0
      ? h(
          "div.mt-2",
          parents.map((parentName) =>
            h(
              "span.badge.bg-primary.me-1",
              {
                style: { cursor: "pointer" },
                on: {
                  click: () => {
                    flick.ctx.current_page = () => CoCoClass(store, parentName);
                    flick.ctx.page_title = `Class: ${parentName}`;
                    flick.redraw();
                  },
                },
              },
              parentName,
            ),
          ),
        )
      : h("p.mt-2", "No parent classes."),
    staticRows.length > 0
      ? Table(PropertyHeader(), staticRows, "Static Properties")
      : h("p.mt-2", "No static properties."),
    dynamicRows.length > 0
      ? Table(PropertyHeader(), dynamicRows, "Dynamic Properties")
      : h("p.mt-2", "No dynamic properties."),
    rows.length > 0
      ? Table(Header(header), rows, "Instances")
      : h("p.mt-2", "No instances of this class yet."),
  ]);
}