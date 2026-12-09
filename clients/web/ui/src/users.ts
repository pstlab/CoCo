import { h, type VNode } from "snabbdom";
import type {
  Access,
  CoCoStore,
  Grant,
  Role,
  Scope,
  UserInfo,
  UserStatus,
} from "@pstlab/coco";
import { flick } from "@ratiosolver/flick";
import { objectDisplayName } from "./helpers";

type StatusFilter = "all" | UserStatus;

interface EditDraft {
  id: string;
  username: string;
  status: UserStatus;
  roleType: "admin" | "user";
  grants: Grant[];
}

let users: UserInfo[] = [];
let statusFilter: StatusFilter = "all";
let loading = false;
let busyUserId: string | null = null;
let errorMsg: string | null = null;
let loadSeq = 0;
let mounted = false;

let editDraft: EditDraft | null = null;
let savingEdit = false;

let showCreateForm = false;
let newUsername = "";
let newPassword = "";
let creatingUser = false;

async function loadUsers(store: CoCoStore): Promise<void> {
  if (!mounted) return;
  const seq = ++loadSeq;
  loading = true;
  errorMsg = null;
  flick.redraw();

  try {
    const list = await store.client.auth.listUsers();
    if (!mounted || seq !== loadSeq) return;
    users = list.sort((a, b) => a.username.localeCompare(b.username));
  } catch (err) {
    if (!mounted || seq !== loadSeq) return;
    errorMsg = err instanceof Error ? err.message : String(err);
  } finally {
    if (mounted && seq === loadSeq) {
      loading = false;
      flick.redraw();
    }
  }
}

function statusBadge(status: UserStatus): VNode {
  const cls =
    status === "active"
      ? "bg-success"
      : status === "pending"
        ? "bg-warning.text-dark"
        : "bg-secondary";
  return h(`span.badge.${cls}`, status);
}

function formatGrant(store: CoCoStore, grant: Grant): string {
  const scopeLabel =
    grant.scope.type === "all-objects"
      ? "all objects"
      : grant.scope.type === "class"
        ? `class:${grant.scope.target}`
        : `object:${store.objects.has(grant.scope.target)
          ? objectDisplayName(store.objects.get(grant.scope.target)!)
          : grant.scope.target
        }`;
  return `${scopeLabel} (${grant.access})`;
}

function roleSummary(store: CoCoStore, role: Role): VNode {
  if (role.type === "admin") {
    return h("span.badge.bg-primary", "admin");
  }
  if (role.grants.length === 0) {
    return h("span.text-body-secondary.small", "user (no grants)");
  }
  return h(
    "div.d-flex.flex-wrap.gap-1",
    role.grants.map((g) =>
      h(
        `span.badge.${g.access === "read-write" ? "bg-info.text-dark" : "bg-light.text-dark.border"}`,
        formatGrant(store, g),
      ),
    ),
  );
}

function startEdit(user: UserInfo): void {
  errorMsg = null;
  editDraft = {
    id: user.id,
    username: user.username,
    status: user.status,
    roleType: user.role.type,
    grants:
      user.role.type === "user"
        ? user.role.grants.map((g) => ({
          access: g.access,
          scope: { ...g.scope },
        }))
        : [],
  };
  flick.redraw();
}

function defaultScope(store: CoCoStore, type: Scope["type"]): Scope {
  if (type === "all-objects") return { type: "all-objects" };
  if (type === "class") {
    const firstClass = Array.from(store.classes.keys()).sort()[0] ?? "";
    return { type: "class", target: firstClass };
  }
  const firstObj = Array.from(store.objects.keys()).sort()[0] ?? "";
  return { type: "object", target: firstObj };
}

async function saveEdit(store: CoCoStore): Promise<void> {
  if (!editDraft || savingEdit) return;

  if (editDraft.roleType === "user") {
    for (const g of editDraft.grants) {
      if (g.scope.type !== "all-objects" && !g.scope.target.trim()) {
        errorMsg = "Every class or object grant must have a target selected.";
        flick.redraw();
        return;
      }
    }
  }

  const role: Role =
    editDraft.roleType === "admin"
      ? { type: "admin" }
      : { type: "user", grants: editDraft.grants };

  savingEdit = true;
  errorMsg = null;
  flick.redraw();

  try {
    const updated = await store.client.auth.updateUser(editDraft.id, {
      status: editDraft.status,
      role,
    });
    if (!mounted) return;
    users = users.map((u) => (u.id === updated.id ? updated : u));
    editDraft = null;
  } catch (err) {
    if (!mounted) return;
    errorMsg = err instanceof Error ? err.message : String(err);
  } finally {
    savingEdit = false;
    if (mounted) flick.redraw();
  }
}

async function quickApprove(store: CoCoStore, user: UserInfo): Promise<void> {
  if (busyUserId) return;
  busyUserId = user.id;
  errorMsg = null;
  flick.redraw();

  try {
    const updated = await store.client.auth.updateUser(user.id, { status: "active" });
    if (!mounted) return;
    users = users.map((u) => (u.id === updated.id ? updated : u));
    if (editDraft?.id === updated.id) editDraft.status = updated.status;
  } catch (err) {
    if (!mounted) return;
    errorMsg = err instanceof Error ? err.message : String(err);
  } finally {
    busyUserId = null;
    if (mounted) flick.redraw();
  }
}

async function removeUser(store: CoCoStore, user: UserInfo): Promise<void> {
  if (busyUserId) return;
  if (!window.confirm(`Delete user "${user.username}"? This cannot be undone.`)) return;

  busyUserId = user.id;
  errorMsg = null;
  flick.redraw();

  try {
    await store.client.auth.deleteUser(user.id);
    if (!mounted) return;
    users = users.filter((u) => u.id !== user.id);
    if (editDraft?.id === user.id) editDraft = null;
  } catch (err) {
    if (!mounted) return;
    errorMsg = err instanceof Error ? err.message : String(err);
  } finally {
    busyUserId = null;
    if (mounted) flick.redraw();
  }
}

async function createUser(store: CoCoStore, e: Event): Promise<void> {
  e.preventDefault();
  if (creatingUser) return;

  creatingUser = true;
  errorMsg = null;
  flick.redraw();

  try {
    const created = await store.client.auth.register(newUsername.trim(), newPassword);
    if (!mounted) return;
    users = [...users, created].sort((a, b) => a.username.localeCompare(b.username));
    newUsername = "";
    newPassword = "";
    showCreateForm = false;
  } catch (err) {
    if (!mounted) return;
    errorMsg = err instanceof Error ? err.message : String(err);
  } finally {
    creatingUser = false;
    if (mounted) flick.redraw();
  }
}

function GrantRow(store: CoCoStore, grant: Grant, index: number): VNode {
  const classNames = Array.from(store.classes.keys()).sort();
  const sortedObjects = Array.from(store.objects.values()).sort((a, b) =>
    objectDisplayName(a).localeCompare(objectDisplayName(b)),
  );

  const renderTargetControl = (): VNode => {
    if (grant.scope.type === "all-objects") {
      return h("input.form-control.form-control-sm", {
        attrs: { type: "text", placeholder: "All objects" },
        props: { value: "All objects", disabled: true },
      });
    }

    if (grant.scope.type === "class") {
      const target = grant.scope.target;
      const options =
        target && !classNames.includes(target) ? [target, ...classNames] : classNames;
      return h(
        "select.form-select.form-select-sm",
        {
          on: {
            change: (e: Event) => {
              if (!editDraft) return;
              const value = (e.target as HTMLSelectElement).value;
              editDraft.grants[index] = {
                ...grant,
                scope: { type: "class", target: value },
              };
              flick.redraw();
            },
          },
        },
        [
          options.length === 0
            ? h("option", { attrs: { value: "" }, props: { selected: true } }, "(no classes)")
            : null,
          ...options.map((clsName) =>
            h(
              "option",
              { attrs: { value: clsName }, props: { selected: clsName === target } },
              clsName,
            ),
          ),
        ],
      );
    }

    const target = grant.scope.target;
    const hasTarget = sortedObjects.some((o) => o.id === target);
    return h(
      "select.form-select.form-select-sm",
      {
        on: {
          change: (e: Event) => {
            if (!editDraft) return;
            const value = (e.target as HTMLSelectElement).value;
            editDraft.grants[index] = {
              ...grant,
              scope: { type: "object", target: value },
            };
            flick.redraw();
          },
        },
      },
      [
        target && !hasTarget
          ? h("option", { attrs: { value: target }, props: { selected: true } }, target)
          : null,
        sortedObjects.length === 0 && !target
          ? h("option", { attrs: { value: "" }, props: { selected: true } }, "(no objects)")
          : null,
        ...sortedObjects.map((obj) =>
          h(
            "option",
            { attrs: { value: obj.id }, props: { selected: obj.id === target } },
            `${objectDisplayName(obj)} (${obj.id})`,
          ),
        ),
      ],
    );
  };

  return h("div.row.g-2.align-items-center.mb-2", [
    h("div.col-md-3", [
      h(
        "select.form-select.form-select-sm",
        {
          on: {
            change: (e: Event) => {
              if (!editDraft) return;
              const nextType = (e.target as HTMLSelectElement).value as Scope["type"];
              editDraft.grants[index] = {
                ...grant,
                scope: defaultScope(store, nextType),
              };
              flick.redraw();
            },
          },
        },
        (["all-objects", "class", "object"] as const).map((t) =>
          h(
            "option",
            { attrs: { value: t }, props: { selected: grant.scope.type === t } },
            t,
          ),
        ),
      ),
    ]),
    h("div.col-md-5", [renderTargetControl()]),
    h("div.col-md-3", [
      h(
        "select.form-select.form-select-sm",
        {
          on: {
            change: (e: Event) => {
              if (!editDraft) return;
              const access = (e.target as HTMLSelectElement).value as Access;
              editDraft.grants[index] = { ...grant, access };
              flick.redraw();
            },
          },
        },
        (["read", "read-write"] as const).map((acc) =>
          h(
            "option",
            { attrs: { value: acc }, props: { selected: grant.access === acc } },
            acc,
          ),
        ),
      ),
    ]),
    h("div.col-md-1.text-end", [
      h(
        "button.btn.btn-sm.btn-outline-danger",
        {
          attrs: { type: "button", title: "Remove grant" },
          on: {
            click: () => {
              if (!editDraft) return;
              editDraft.grants.splice(index, 1);
              flick.redraw();
            },
          },
        },
        h("i.fa-solid.fa-trash"),
      ),
    ]),
  ]);
}

function EditUserCard(store: CoCoStore, draft: EditDraft): VNode {
  return h("div.card.mt-3", [
    h("div.card-header.d-flex.justify-content-between.align-items-center", [
      h("span", [
        h("i.fa-solid.fa-user-pen.me-2"),
        "Edit user: ",
        h("strong", draft.username),
      ]),
      h("button.btn-close", {
        attrs: { type: "button", "aria-label": "Close" },
        on: {
          click: () => {
            editDraft = null;
            flick.redraw();
          },
        },
      }),
    ]),
    h("div.card-body", [
      h("div.row.g-3", [
        h("div.col-md-6", [
          h("label.form-label", { attrs: { for: "coco-edit-status" } }, "Status"),
          h(
            "select.form-select",
            {
              attrs: { id: "coco-edit-status" },
              on: {
                change: (e: Event) => {
                  draft.status = (e.target as HTMLSelectElement).value as UserStatus;
                  flick.redraw();
                },
              },
            },
            (["pending", "active", "disabled"] as const).map((s) =>
              h(
                "option",
                { attrs: { value: s }, props: { selected: draft.status === s } },
                s,
              ),
            ),
          ),
        ]),
        h("div.col-md-6", [
          h("label.form-label", { attrs: { for: "coco-edit-role" } }, "Role"),
          h(
            "select.form-select",
            {
              attrs: { id: "coco-edit-role" },
              on: {
                change: (e: Event) => {
                  draft.roleType = (e.target as HTMLSelectElement).value as "admin" | "user";
                  flick.redraw();
                },
              },
            },
            (["admin", "user"] as const).map((r) =>
              h(
                "option",
                { attrs: { value: r }, props: { selected: draft.roleType === r } },
                r,
              ),
            ),
          ),
        ]),
      ]),
      draft.roleType === "user"
        ? h("div.mt-3", [
          h("div.d-flex.justify-content-between.align-items-center.mb-2", [
            h("label.form-label.mb-0", "Grants"),
            h(
              "button.btn.btn-sm.btn-outline-primary",
              {
                attrs: { type: "button" },
                on: {
                  click: () => {
                    draft.grants.push({
                      scope: { type: "all-objects" },
                      access: "read",
                    });
                    flick.redraw();
                  },
                },
              },
              [h("i.fa-solid.fa-plus.me-1"), "Add grant"],
            ),
          ]),
          draft.grants.length > 0
            ? h(
              "div",
              draft.grants.map((grant, idx) => GrantRow(store, grant, idx)),
            )
            : h("p.text-body-secondary.small.mb-0", "No grants assigned."),
        ])
        : null,
    ]),
    h("div.card-footer.d-flex.justify-content-end.gap-2", [
      h(
        "button.btn.btn-sm.btn-secondary",
        {
          attrs: { type: "button" },
          props: { disabled: savingEdit },
          on: {
            click: () => {
              editDraft = null;
              flick.redraw();
            },
          },
        },
        "Cancel",
      ),
      h(
        "button.btn.btn-sm.btn-primary",
        {
          attrs: { type: "button" },
          props: { disabled: savingEdit },
          on: { click: () => void saveEdit(store) },
        },
        savingEdit ? "Saving..." : "Save changes",
      ),
    ]),
  ]);
}

function CreateUserCard(store: CoCoStore): VNode {
  return h("div.card.mt-3", [
    h("div.card-header", [h("i.fa-solid.fa-user-plus.me-2"), "Register new user"]),
    h("form", { on: { submit: (e: Event) => void createUser(store, e) } }, [
      h("div.card-body.row.g-2", [
        h("div.col-md-5", [
          h("input.form-control.form-control-sm", {
            attrs: {
              type: "text",
              placeholder: "Username",
              required: true,
              autocomplete: "off",
            },
            props: { value: newUsername },
            on: {
              input: (e: Event) => {
                newUsername = (e.target as HTMLInputElement).value;
              },
            },
          }),
        ]),
        h("div.col-md-5", [
          h("input.form-control.form-control-sm", {
            attrs: {
              type: "password",
              placeholder: "Password",
              required: true,
              autocomplete: "new-password",
            },
            props: { value: newPassword },
            on: {
              input: (e: Event) => {
                newPassword = (e.target as HTMLInputElement).value;
              },
            },
          }),
        ]),
        h("div.col-md-2.d-grid", [
          h(
            "button.btn.btn-sm.btn-primary",
            { attrs: { type: "submit" }, props: { disabled: creatingUser } },
            creatingUser ? "Creating..." : "Create",
          ),
        ]),
      ]),
    ]),
  ]);
}

export function UsersPage(store: CoCoStore): VNode {
  if (!store.isAdmin) {
    return h(
      "div.container.mt-3",
      h("div.alert.alert-warning", "Administrator privileges are required to manage users."),
    );
  }

  const counts: Record<StatusFilter, number> = {
    all: users.length,
    pending: users.filter((u) => u.status === "pending").length,
    active: users.filter((u) => u.status === "active").length,
    disabled: users.filter((u) => u.status === "disabled").length,
  };

  const filtered =
    statusFilter === "all" ? users : users.filter((u) => u.status === statusFilter);
  const currentUserId = store.claims?.sub;

  return h(
    "div.container.mt-2",
    {
      key: "users-page",
      hook: {
        insert: () => {
          mounted = true;
          queueMicrotask(() => {
            if (mounted) void loadUsers(store);
          });
        },
        destroy: () => {
          mounted = false;
          loadSeq += 1;
          editDraft = null;
          showCreateForm = false;
          errorMsg = null;
        },
      },
    },
    [
      h("div.d-flex.flex-wrap.justify-content-between.align-items-center.gap-2", [
        h(
          "div.btn-group.btn-group-sm",
          { attrs: { role: "group", "aria-label": "Filter users by status" } },
          (["all", "pending", "active", "disabled"] as const).map((status) =>
            h(
              `button.btn.${statusFilter === status ? "btn-primary" : "btn-outline-secondary"}`,
              {
                attrs: { type: "button" },
                on: {
                  click: () => {
                    statusFilter = status;
                    flick.redraw();
                  },
                },
              },
              `${status.charAt(0).toUpperCase() + status.slice(1)} (${counts[status]})`,
            ),
          ),
        ),
        h("div.d-flex.gap-2", [
          h(
            "button.btn.btn-sm.btn-outline-primary",
            {
              attrs: { type: "button" },
              on: {
                click: () => {
                  showCreateForm = !showCreateForm;
                  flick.redraw();
                },
              },
            },
            [h("i.fa-solid.fa-user-plus.me-1"), showCreateForm ? "Close" : "New user"],
          ),
          h(
            "button.btn.btn-sm.btn-outline-secondary",
            {
              attrs: { type: "button", title: "Reload users" },
              props: { disabled: loading },
              on: { click: () => void loadUsers(store) },
            },
            h(`i.fa-solid.fa-rotate-right${loading ? ".fa-spin" : ""}`),
          ),
        ]),
      ]),

      errorMsg ? h("div.alert.alert-danger.mt-2.py-2.mb-0", errorMsg) : null,
      showCreateForm ? CreateUserCard(store) : null,
      editDraft ? EditUserCard(store, editDraft) : null,

      loading && users.length === 0
        ? h("p.text-body-secondary.mt-3", "Loading users...")
        : filtered.length === 0
          ? h("p.text-body-secondary.mt-3", "No users found.")
          : h("div.table-responsive.mt-3", [
            h("table.table.table-hover.align-middle", [
              h("thead", [
                h("tr", [
                  h("th", "Username"),
                  h("th", { style: { width: "7rem" } }, "Status"),
                  h("th", "Role & Grants"),
                  h("th.text-end", { style: { width: "9rem" } }, "Actions"),
                ]),
              ]),
              h(
                "tbody",
                filtered.map((user) => {
                  const isSelf = user.id === currentUserId;
                  const isBusy = busyUserId === user.id;
                  return h("tr", { key: user.id }, [
                    h("td", [
                      h("span.fw-medium", user.username),
                      isSelf ? h("span.badge.bg-secondary.ms-2", "you") : null,
                    ]),
                    h("td", [statusBadge(user.status)]),
                    h("td", [roleSummary(store, user.role)]),
                    h("td.text-end", [
                      h("div.btn-group.btn-group-sm", [
                        user.status === "pending"
                          ? h(
                            "button.btn.btn-outline-success",
                            {
                              attrs: { type: "button", title: "Approve user" },
                              props: { disabled: isBusy },
                              on: { click: () => void quickApprove(store, user) },
                            },
                            h("i.fa-solid.fa-check"),
                          )
                          : null,
                        h(
                          "button.btn.btn-outline-secondary",
                          {
                            attrs: { type: "button", title: "Edit user" },
                            props: { disabled: isBusy },
                            on: { click: () => startEdit(user) },
                          },
                          h("i.fa-solid.fa-pen"),
                        ),
                        h(
                          "button.btn.btn-outline-danger",
                          {
                            attrs: {
                              type: "button",
                              title: isSelf
                                ? "Cannot delete your own account"
                                : "Delete user",
                            },
                            props: { disabled: isSelf || isBusy },
                            on: { click: () => void removeUser(store, user) },
                          },
                          h("i.fa-solid.fa-trash"),
                        ),
                      ]),
                    ]),
                  ]);
                }),
              ),
            ]),
          ]),
    ],
  );
}