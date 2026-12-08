import type {
  CoCoClass,
  CoCoObject,
  CoCoProperty,
  CoCoStore,
  CoCoValue,
} from "@pstlab/coco";

export function valueToString(value: CoCoValue): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return `[${value.map((v) => String(v)).join(", ")}]`;
  return String(value);
}

export function objectDisplayName(obj: CoCoObject): string {
  const name = obj.properties?.name;
  return typeof name === "string" && name.length > 0 ? name : obj.id;
}

/** Risolve tutte le classi raggiungibili (dirette + antenati) in ordine topologico. */
export function resolveHierarchy(
  store: CoCoStore,
  classNames: Iterable<string>,
): CoCoClass[] {
  const visited = new Set<string>();
  const result: CoCoClass[] = [];

  const visit = (name: string): void => {
    if (visited.has(name)) return;
    visited.add(name);
    const cls = store.classes.get(name);
    if (!cls) return;
    result.push(cls);
    for (const parent of cls.parents ?? []) {
      visit(parent);
    }
  };

  for (const name of classNames) visit(name);
  return result;
}

export function getEffectiveProperties(
  store: CoCoStore,
  classNames: Iterable<string>,
): {
  staticProps: Map<string, CoCoProperty>;
  dynamicProps: Map<string, CoCoProperty>;
} {
  const staticProps = new Map<string, CoCoProperty>();
  const dynamicProps = new Map<string, CoCoProperty>();

  for (const cls of resolveHierarchy(store, classNames)) {
    for (const [k, v] of Object.entries(cls.static_properties ?? {})) {
      if (!staticProps.has(k)) staticProps.set(k, v);
    }
    for (const [k, v] of Object.entries(cls.dynamic_properties ?? {})) {
      if (!dynamicProps.has(k)) dynamicProps.set(k, v);
    }
  }

  return { staticProps, dynamicProps };
}

/** Restituisce tutti gli oggetti istanza della classe (diretta o tramite sottoclasse). */
export function getClassInstances(
  store: CoCoStore,
  className: string,
): CoCoObject[] {
  const instances: CoCoObject[] = [];
  for (const obj of store.objects.values()) {
    if (
      obj.classes.includes(className) ||
      resolveHierarchy(store, obj.classes).some((c) => c.name === className)
    ) {
      instances.push(obj);
    }
  }
  return instances;
}

/** Firma leggera dello schema classi per rilevare cambiamenti strutturali. */
export function classesSchemaKey(store: CoCoStore): string {
  return Array.from(store.classes.values())
    .map((c) => c.name)
    .sort()
    .join("|");
}