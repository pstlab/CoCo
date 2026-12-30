import { AuthClient } from "./auth.js";
import { HttpClient, type HttpClientOptions } from "./http.js";
import type { CoCoClass, CoCoDomain, CoCoObject, CoCoRule, CoCoValue, NewCoCoObject, ObjectHistory, PlannerSnapshot, PlannerSummary, } from "./types.js";
import { CoCoWebSocket, type WebSocketOptions } from "./ws.js";

export interface CoCoClientOptions extends HttpClientOptions {
  ws?: WebSocketOptions;
}

export interface HistoryOptions {
  from: string | Date;
  to?: string | Date;
  properties?: string[];
}

export class CoCoClient {
  readonly http: HttpClient;
  readonly auth: AuthClient;
  readonly ws: CoCoWebSocket;

  constructor(options: CoCoClientOptions) {
    this.http = new HttpClient(options);
    this.auth = new AuthClient(this.http);
    this.ws = new CoCoWebSocket(this.http, options.ws);
  }

  // ---- Classes ----

  getClasses(): Promise<CoCoClass[]> {
    return this.http.request<CoCoClass[]>("GET", "/classes");
  }

  getClass(name: string): Promise<CoCoClass> {
    return this.http.request<CoCoClass>("GET", `/classes/${encodeURIComponent(name)}`);
  }

  createClass(cls: CoCoClass): Promise<void> {
    return this.http.request<void>("POST", "/classes", { body: cls });
  }

  // ---- Rules ----

  getRules(): Promise<CoCoRule[]> {
    return this.http.request<CoCoRule[]>("GET", "/rules");
  }

  getRule(name: string): Promise<CoCoRule> {
    return this.http.request<CoCoRule>("GET", `/rules/${encodeURIComponent(name)}`);
  }

  createRule(rule: CoCoRule): Promise<void> {
    return this.http.request<void>("POST", "/rules", { body: rule });
  }

  // ---- Domains ----

  getDomains(): Promise<CoCoDomain[]> {
    return this.http.request<CoCoDomain[]>("GET", "/domains");
  }

  getDomain(name: string): Promise<CoCoDomain> {
    return this.http.request<CoCoDomain>("GET", `/domains/${encodeURIComponent(name)}`);
  }

  createDomain(domain: CoCoDomain): Promise<void> {
    return this.http.request<void>("POST", "/domains", { body: domain });
  }

  // ---- Planners ----

  getPlanners(): Promise<PlannerSummary[]> {
    return this.http.request<PlannerSummary[]>("GET", "/planners");
  }

  getPlanner(name: string): Promise<PlannerSnapshot> {
    return this.http.request<PlannerSnapshot>("GET", `/planners/${encodeURIComponent(name)}`);
  }

  // ---- Objects, Values & History ----

  getObjects(classes?: string[]): Promise<CoCoObject[]> {
    const query = classes && classes.length > 0 ? { classes: classes.join(",") } : undefined;
    return this.http.request<CoCoObject[]>("GET", "/objects", { query });
  }

  getObject(id: string): Promise<CoCoObject> {
    return this.http.request<CoCoObject>("GET", `/objects/${encodeURIComponent(id)}`);
  }

  async createObject(object: NewCoCoObject): Promise<string> {
    const res = await this.http.request<{ id: string }>("POST", "/objects", { body: object });
    return res.id;
  }

  setValues(objectId: string, values: Record<string, CoCoValue>, timestamp?: string | Date,): Promise<void> {
    const ts = timestamp instanceof Date ? timestamp.toISOString() : timestamp;
    return this.http.request<void>(
      "PATCH",
      `/objects/${encodeURIComponent(objectId)}`,
      { body: values, query: { timestamp: ts } },
    );
  }

  getObjectHistory(objectId: string, options: HistoryOptions): Promise<ObjectHistory> {
    const from = options.from instanceof Date ? options.from.toISOString() : options.from;
    const to = options.to instanceof Date ? options.to.toISOString() : options.to;
    const properties = options.properties && options.properties.length > 0 ? options.properties.join(",") : undefined;

    return this.http.request<ObjectHistory>(
      "GET",
      `/objects/${encodeURIComponent(objectId)}/history`,
      { query: { from, to, properties } },
    );
  }
}