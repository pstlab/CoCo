import type { CoCoClient } from "./client.js";
import type { CoCoClass, CoCoDomain, CoCoEvent, CoCoObject, CoCoRule, PlannerSnapshot, Role } from "./types.js";

export interface SessionClaims {
  sub: string;
  username?: string;
  role: Role;
  iat: number;
  exp: number;
}

export type StoreListener = () => void;

export class CoCoStore {
  readonly classes = new Map<string, CoCoClass>();
  readonly rules = new Map<string, CoCoRule>();
  readonly domains = new Map<string, CoCoDomain>();
  readonly planners = new Map<string, PlannerSnapshot>();
  readonly objects = new Map<string, CoCoObject>();

  connected = false;
  claims: SessionClaims | null = null;
  username: string | null = null;

  private readonly listeners = new Set<StoreListener>();
  private readonly unsubs: (() => void)[];
  private hasOpenedOnce = false;
  private sessionGen = 0;

  constructor(readonly client: CoCoClient) {
    this.claims = decodeClaims(client.http.storage.getTokens()?.access_token);
    this.unsubs = [
      client.ws.onEvent((ev) => this.applyEvent(ev)),
      client.ws.onOpen(() => {
        this.connected = true;
        if (this.hasOpenedOnce) {
          void this.fetchSnapshot(this.sessionGen).catch(() => { });
        } else {
          this.hasOpenedOnce = true;
          this.emit();
        }
      }),
      client.ws.onClose(() => {
        if (this.connected) {
          this.connected = false;
          this.emit();
        }
      }),
      client.http.onAuthExpired(() => this.logout()),
      client.http.onTokensRefreshed((tokens) => {
        this.claims = decodeClaims(tokens.access_token);
        this.emit();
      }),
    ];
  }

  get isAuthenticated(): boolean {
    return this.claims !== null;
  }

  get isAdmin(): boolean {
    return this.claims?.role.type === "admin";
  }

  subscribe(listener: StoreListener): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  async login(username: string, password: string): Promise<void> {
    const tokens = await this.client.auth.login(username, password);
    this.username = username;
    this.claims = decodeClaims(tokens.access_token);
    await this.sync();
  }

  logout(): void {
    this.sessionGen += 1;
    this.hasOpenedOnce = false;
    this.client.ws.disconnect();
    this.client.auth.logout();
    this.classes.clear();
    this.rules.clear();
    this.domains.clear();
    this.planners.clear();
    this.objects.clear();
    this.claims = null;
    this.username = null;
    this.connected = false;
    this.emit();
  }

  /** Loads the initial REST snapshot and opens the WebSocket event stream. */
  async sync(): Promise<void> {
    this.claims = decodeClaims(this.client.http.storage.getTokens()?.access_token);
    if (!this.claims) return;

    const gen = ++this.sessionGen;
    this.hasOpenedOnce = false;
    await this.fetchSnapshot(gen);
    if (gen !== this.sessionGen) return;

    this.client.ws.connect();
  }

  dispose(): void {
    this.sessionGen += 1;
    for (const unsub of this.unsubs) unsub();
    this.unsubs.length = 0;
    this.client.ws.disconnect();
    this.listeners.clear();
  }

  private async fetchSnapshot(gen: number): Promise<void> {
    const [classes, rules, domains, objects, summaries] = await Promise.all([
      this.client.getClasses(),
      this.client.getRules(),
      this.client.getDomains(),
      this.client.getObjects(),
      this.client.getPlanners(),
    ]);

    const snapshots = await Promise.all(
      summaries.map((s) => this.client.getPlanner(s.name).catch((): PlannerSnapshot => s)),
    );

    if (gen !== this.sessionGen) return;

    this.classes.clear();
    for (const c of classes) this.classes.set(c.name, c);

    this.rules.clear();
    for (const r of rules) this.rules.set(r.name, r);

    this.domains.clear();
    for (const d of domains) this.domains.set(d.name, d);

    this.planners.clear();
    for (const p of snapshots) this.planners.set(p.name, p);

    this.objects.clear();
    for (const o of objects) this.objects.set(o.id, o);

    this.emit();
  }

  private applyEvent(ev: CoCoEvent): void {
    switch (ev.type) {
      case "class-created":
        this.classes.set(ev.class.name, ev.class);
        break;
      case "rule-created":
        this.rules.set(ev.rule.name, ev.rule);
        break;
      case "domain-created":
        this.domains.set(ev.domain.name, ev.domain);
        break;
      case "planner-updated": {
        const prev = this.planners.get(ev.planner.name);
        const plan = ev.planner.plan !== undefined ? ev.planner.plan : ev.planner.state === "replanning" ? prev?.plan : undefined;
        this.planners.set(ev.planner.name, plan !== undefined ? { ...ev.planner, plan } : ev.planner,);
        break;
      }
      case "object-created":
        this.objects.set(ev.object.id, ev.object);
        break;
      case "class-added-to-object": {
        const obj = this.objects.get(ev.object_id);
        if (obj && !obj.classes.includes(ev.class_name)) {
          this.objects.set(ev.object_id, { ...obj, classes: [...obj.classes, ev.class_name], });
        }
        break;
      }
      case "properties-updated": {
        const obj = this.objects.get(ev.object_id);
        if (obj) {
          this.objects.set(ev.object_id, { ...obj, properties: { ...obj.properties, ...ev.properties }, });
        }
        break;
      }
      case "values-updated": {
        const obj = this.objects.get(ev.object_id);
        if (obj) {
          const next = { ...obj.values };
          for (const [k, value] of Object.entries(ev.values)) {
            next[k] = { value, timestamp: ev.timestamp };
          }
          this.objects.set(ev.object_id, { ...obj, values: next });
        }
        break;
      }
    }
    this.emit();
  }

  private emit(): void {
    for (const fn of this.listeners) fn();
  }
}

function decodeClaims(token?: string): SessionClaims | null {
  if (!token) return null;
  const payload = token.split(".")[1];
  if (!payload) return null;
  try {
    const base64 = payload.replace(/-/g, "+").replace(/_/g, "/");
    const padded = base64.padEnd(base64.length + ((4 - (base64.length % 4)) % 4), "=");
    const bytes = Uint8Array.from(atob(padded), (c) => c.charCodeAt(0));
    return JSON.parse(new TextDecoder().decode(bytes)) as SessionClaims;
  } catch {
    return null;
  }
}