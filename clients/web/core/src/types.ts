export type CoCoPropertyKind =
  | { type: "bool"; default?: boolean }
  | { type: "int"; default?: number; min?: number; max?: number }
  | { type: "float"; default?: number; min?: number; max?: number }
  | { type: "string"; default?: string }
  | { type: "symbol"; default?: string; allowed_values?: string[] }
  | { type: "object"; default?: string; classes: string[] }
  | { type: "bool-array"; default?: boolean[] }
  | { type: "int-array"; default?: number[]; min?: number; max?: number }
  | { type: "float-array"; default?: number[]; min?: number; max?: number }
  | { type: "string-array"; default?: string[] }
  | { type: "symbol-array"; default?: string[]; allowed_values?: string[] }
  | { type: "object-array"; default?: string[]; classes: string[] };

export type CoCoProperty = CoCoPropertyKind & {
  description?: string;
};

export interface CoCoClass {
  name: string;
  description?: string;
  parents?: string[] | null;
  static_properties?: Record<string, CoCoProperty> | null;
  dynamic_properties?: Record<string, CoCoProperty> | null;
}

export interface CoCoRule {
  name: string;
  content: string;
}

export interface CoCoDomain {
  name: string;
  description?: string;
  kind: string;
  content: string;
  predicates?: string[];
}

export type PlannerState =
  | "idle"
  | "reasoning"
  | "ready"
  | "executing"
  | "replanning"
  | "executed"
  | "inconsistent"
  | "aborted"
  | "error";

export interface PlannerSummary {
  name: string;
  domain?: string;
  kind: string;
  state: PlannerState;
}

export interface PlannerSnapshot extends PlannerSummary {
  error?: string;
  plan?: unknown;
}

export type CoCoValue =
  | null
  | boolean
  | number
  | string
  | boolean[]
  | number[]
  | string[];

export interface TimedValue {
  value: CoCoValue;
  /** RFC 3339 timestamp */
  timestamp: string;
}

export interface CoCoObject {
  id: string;
  classes: string[];
  properties?: Record<string, CoCoValue>;
  values?: Record<string, TimedValue>;
}

export interface NewCoCoObject {
  id?: string;
  classes: string[];
  properties?: Record<string, CoCoValue>;
  values?: Record<string, TimedValue>;
}

export type ObjectHistory = Record<string, TimedValue[]>;

export type CoCoEvent =
  | { type: "class-created"; class: CoCoClass }
  | { type: "rule-created"; rule: CoCoRule }
  | { type: "domain-created"; domain: CoCoDomain }
  | { type: "planner-updated"; planner: PlannerSnapshot }
  | { type: "object-created"; object: CoCoObject }
  | { type: "class-added-to-object"; object_id: string; class_name: string }
  | { type: "properties-updated"; object_id: string; properties: Record<string, CoCoValue> }
  | { type: "values-updated"; object_id: string; values: Record<string, CoCoValue>; timestamp: string };

export type UserStatus = "pending" | "active" | "disabled";
export type Access = "read" | "read-write";

export type Scope =
  | { type: "all-objects" }
  | { type: "class"; target: string }
  | { type: "object"; target: string };

export interface Grant {
  scope: Scope;
  access: Access;
}

export type Role =
  | { type: "admin" }
  | { type: "user"; grants: Grant[] };

export interface UserInfo {
  id: string;
  username: string;
  status: UserStatus;
  role: Role;
}

export interface UserUpdate {
  status?: UserStatus;
  role?: Role;
}

export interface TokenPair {
  access_token: string;
  refresh_token: string;
  token_type: "Bearer";
  expires_in: number;
}