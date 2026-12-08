import { h, type VNode } from "snabbdom";
import type { CoCoStore } from "@pstlab/coco";
import { Dropdown, Modal } from "bootstrap";
import { flick } from "@ratiosolver/flick";

let username = "";
let password = "";
let loginError: string | null = null;
let submitting = false;
let loginModal: Modal | null = null;
let dropdown: Dropdown | null = null;

export function UserButton(store: CoCoStore): VNode {
  const authenticated = store.isAuthenticated;
  const displayLabel = store.username ?? store.claims?.sub ?? "Account";

  const handleLogin = async (e?: Event): Promise<void> => {
    e?.preventDefault();
    if (submitting) return;
    submitting = true;
    loginError = null;
    flick.redraw();

    try {
      await store.login(username, password);
      password = "";
      loginModal?.hide();
    } catch (err) {
      loginError = err instanceof Error ? err.message : String(err);
    } finally {
      submitting = false;
      flick.redraw();
    }
  };

  return h("div.btn-group", [
    h(
      "button.btn.dropdown-toggle",
      {
        attrs: { type: "button", "data-bs-toggle": "dropdown" },
        hook: {
          insert: (vnode) => {
            dropdown = Dropdown.getOrCreateInstance(vnode.elm as Element);
          },
          update: (_old, vnode) => {
            dropdown = Dropdown.getOrCreateInstance(vnode.elm as Element);
          },
          destroy: () => {
            dropdown?.dispose();
            dropdown = null;
          },
        },
        on: { click: () => dropdown?.toggle() },
      },
      [
        h("i.fas.fa-user-circle"),
        ...(authenticated ? [h("span.ms-1", displayLabel)] : []),
      ],
    ),
    h("ul.dropdown-menu.dropdown-menu-end", [
      authenticated
        ? h(
            "li",
            h(
              "button.dropdown-item",
              {
                attrs: { type: "button" },
                on: {
                  click: () => {
                    store.logout();
                    flick.redraw();
                  },
                },
              },
              "Logout",
            ),
          )
        : h(
            "li",
            h(
              "button.dropdown-item",
              {
                attrs: { type: "button" },
                on: {
                  click: () => {
                    loginError = null;
                    flick.redraw();
                    loginModal?.show();
                  },
                },
              },
              "Login",
            ),
          ),
    ]),
    h(
      "div.modal.fade",
      {
        hook: {
          insert: (vnode) => {
            const modalElement = vnode.elm as Element;
            loginModal = Modal.getOrCreateInstance(modalElement);
            modalElement.addEventListener("hide.bs.modal", () => {
              const userButton = document.querySelector<HTMLButtonElement>(
                ".btn-group .btn.dropdown-toggle",
              );
              if (userButton) {
                setTimeout(() => userButton.focus(), 0);
              }
            });
          },
          update: (_old, vnode) => {
            loginModal = Modal.getOrCreateInstance(vnode.elm as Element);
          },
          destroy: () => {
            loginModal?.dispose();
            loginModal = null;
          },
        },
      },
      [
        h("div.modal-dialog", [
          h("div.modal-content", [
            h("div.modal-header", [
              h("h5.modal-title", "Login"),
              h("button.btn-close", {
                attrs: {
                  type: "button",
                  "data-bs-dismiss": "modal",
                  "aria-label": "Close",
                },
              }),
            ]),
            h("form", { on: { submit: (e: Event) => void handleLogin(e) } }, [
              h("div.modal-body", [
                loginError
                  ? h("div.alert.alert-danger.py-2", loginError)
                  : null,
                h("div.mb-3", [
                  h(
                    "label.form-label",
                    { attrs: { for: "coco-login-username" } },
                    "Username",
                  ),
                  h("input.form-control", {
                    attrs: {
                      id: "coco-login-username",
                      type: "text",
                      autocomplete: "username",
                      required: true,
                    },
                    props: { value: username },
                    on: {
                      input: (event: Event) => {
                        username = (event.target as HTMLInputElement).value;
                      },
                    },
                  }),
                ]),
                h("div.mb-3", [
                  h(
                    "label.form-label",
                    { attrs: { for: "coco-login-password" } },
                    "Password",
                  ),
                  h("input.form-control", {
                    attrs: {
                      id: "coco-login-password",
                      type: "password",
                      autocomplete: "current-password",
                      required: true,
                    },
                    props: { value: password },
                    on: {
                      input: (event: Event) => {
                        password = (event.target as HTMLInputElement).value;
                      },
                    },
                  }),
                ]),
              ]),
              h("div.modal-footer", [
                h(
                  "button.btn.btn-secondary",
                  { attrs: { type: "button", "data-bs-dismiss": "modal" } },
                  "Cancel",
                ),
                h(
                  "button.btn.btn-primary",
                  { attrs: { type: "submit", disabled: submitting } },
                  submitting ? "Logging in..." : "Login",
                ),
              ]),
            ]),
          ]),
        ]),
      ],
    ),
  ]);
}