import { h, type VNode } from "snabbdom";
import type { CoCoStore } from "@pstlab/coco";
import { flick, ListGroup, ListGroupItem } from "@ratiosolver/flick";
import hljs from "highlight.js/lib/core";
import "highlight.js/styles/github.css";

hljs.registerLanguage("riddle", (api) => ({
  name: "RiDDLe",
  keywords: {
    keyword: [
      "class", "predicate", "enum", "fact", "goal", "new", "or", "return",
      "this", "origin", "horizon", "start", "end", "duration", "at", "tau",
    ].join(" "),
    type: [
      "bool", "int", "real", "string", "Interval", "Impulse",
      "StateVariable", "ReusableResource", "ConsumableResource",
    ].join(" "),
    literal: "true false",
  },
  contains: [
    api.C_LINE_COMMENT_MODE,
    api.C_BLOCK_COMMENT_MODE,
    api.QUOTE_STRING_MODE,
    api.C_NUMBER_MODE,
  ],
}));

hljs.registerLanguage("pddl", (api) => ({
  name: "PDDL",
  case_insensitive: true,
  keywords: {
    $pattern: ":?[A-Za-z_][\\w-]*",
    keyword: [
      "define", "domain", "problem", ":requirements", ":types", ":constants",
      ":predicates", ":functions", ":action", ":durative-action", ":parameters",
      ":precondition", ":condition", ":effect", ":duration", ":objects",
      ":init", ":goal", ":metric", "and", "or", "not", "imply", "exists",
      "forall", "when", "at", "over", "start", "end", "all", "minimize", "maximize",
    ].join(" "),
  },
  contains: [
    api.COMMENT(";", "$"),
    { className: "variable", begin: /\?[A-Za-z_][\w-]*/ },
    api.NUMBER_MODE,
  ],
}));

export function DomainsList(store: CoCoStore): VNode {
  const domains = Array.from(store.domains.values()).sort((a, b) =>
    a.name.localeCompare(b.name),
  );
  return ListGroup(
    domains.map((domain) =>
      ListGroupItem(
        h("span.d-flex.justify-content-between.align-items-center.w-100", [
          h("span", domain.name),
          h("span.badge.text-bg-secondary.ms-2", domain.kind),
        ]),
        () => {
          flick.ctx.current_page = () => CoCoDomain(store, domain.name);
          flick.ctx.page_title = `Domain: ${domain.name}`;
          flick.redraw();
        },
        flick.ctx.page_title === `Domain: ${domain.name}`,
      ),
    ),
  );
}

export function CoCoDomain(store: CoCoStore, domainName: string): VNode {
  const domain = store.domains.get(domainName);
  if (!domain) {
    return h("div.container.mt-2", h("p.text-muted", `Domain '${domainName}' not found.`));
  }

  const lang = hljs.getLanguage(domain.kind) ? domain.kind : undefined;
  const codeNode = lang
    ? h(`code.hljs.language-${lang}`, {
      props: { innerHTML: hljs.highlight(domain.content, { language: lang }).value },
    })
    : h("code.hljs", domain.content);

  return h("div.container.mt-2", [
    h("div.input-group", [
      h("input.form-control", {
        attrs: { type: "text", value: domain.name, placeholder: "Domain name", disabled: true },
      }),
      h("span.input-group-text", domain.kind),
      h(
        "button.btn.btn-outline-secondary",
        {
          attrs: { type: "button", title: "Copy domain name to clipboard" },
          on: { click: () => void navigator.clipboard.writeText(domain.name) },
        },
        h("i.fa-solid.fa-copy"),
      ),
    ]),
    domain.description ? h("p.text-body-secondary.mt-2.mb-0", domain.description) : null,
    domain.predicates && domain.predicates.length > 0
      ? h("div.mt-2.d-flex.flex-wrap.align-items-center.gap-1", [
        h("small.text-muted.me-1", "Dispatched predicates:"),
        ...domain.predicates.map((p) => h("span.badge.text-bg-light.border.text-dark", p)),
      ])
      : null,
    h(
      "pre.mt-2.p-3.rounded",
      { style: { background: "#f6f8fa", overflowX: "auto" } },
      codeNode,
    ),
  ]);
}