import { h, type VNode } from "snabbdom";
import type { CoCoStore } from "@pstlab/coco";
import { flick, ListGroup, ListGroupItem } from "@ratiosolver/flick";
import hljs from "highlight.js/lib/core";
import "highlight.js/styles/github.css";

hljs.registerLanguage("clips", (api) => ({
  name: "CLIPS",
  case_insensitive: true,
  keywords: {
    $pattern: "[A-Za-z_][\\w$*-]*",
    keyword: [
      "defrule", "deftemplate", "defglobal", "deffacts", "deffunction", "defmethod",
      "declare", "salience", "slot", "multislot", "type", "default", "allowed-symbols", "range",
      "if", "then", "else", "switch", "case", "while", "loop-for-count", "progn", "return",
      "and", "or", "not", "exists", "forall", "logical", "test",
      "bind", "assert", "retract", "modify", "duplicate",
      "do-for-fact", "do-for-all-facts", "any-factp", "find-fact", "find-all-facts",
    ].join(" "),
    built_in: [
      "set-values", "prompt",
      "planner-create", "planner-tell", "planner-start", "planner-stop",
      "planner-task-start", "planner-task-end", "planner-task-delay", "planner-task-fail",
      "printout", "println", "format",
      "create$", "length$", "member$", "nth$", "insert$", "delete$", "replace$", "subseq$",
      "eq", "neq", "min", "max", "abs", "float", "integer", "round", "mod", "div",
      "str-cat", "sym-cat", "str-length", "sub-string", "upcase", "lowcase",
    ].join(" "),
    literal: "TRUE FALSE nil crlf t",
  },
  contains: [
    api.COMMENT(";", "$"),
    api.QUOTE_STRING_MODE,
    { className: "variable", begin: /\$?\?[\w-]+/ },
    { className: "operator", begin: /=>|<=|>=|<>|!=|=|<|>|&|~|\|/ },
    api.NUMBER_MODE,
  ],
}));

export function RulesList(store: CoCoStore): VNode {
  const rules = Array.from(store.rules.values()).sort((a, b) =>
    a.name.localeCompare(b.name),
  );
  return ListGroup(
    rules.map((rule) =>
      ListGroupItem(
        rule.name,
        () => {
          flick.ctx.current_page = () => CoCoRule(store, rule.name);
          flick.ctx.page_title = `Rule: ${rule.name}`;
          flick.redraw();
        },
        flick.ctx.page_title === `Rule: ${rule.name}`,
      ),
    ),
  );
}

export function CoCoRule(store: CoCoStore, ruleName: string): VNode {
  const rule = store.rules.get(ruleName);
  if (!rule) {
    return h("div.container.mt-2", h("p.text-muted", `Rule '${ruleName}' not found.`));
  }

  const highlighted = hljs.highlight(rule.content, { language: "clips" }).value;

  return h("div.container.mt-2", [
    h("div.input-group", [
      h("input.form-control", {
        attrs: { type: "text", value: rule.name, placeholder: "Rule name", disabled: true },
      }),
      h(
        "button.btn.btn-outline-secondary",
        {
          attrs: { type: "button", title: "Copy rule name to clipboard" },
          on: { click: () => void navigator.clipboard.writeText(rule.name) },
        },
        h("i.fa-solid.fa-copy"),
      ),
    ]),
    h(
      "pre.mt-2.p-3.rounded",
      { style: { background: "#f6f8fa", overflowX: "auto" } },
      h("code.hljs.language-clips", { props: { innerHTML: highlighted } }),
    ),
  ]);
}