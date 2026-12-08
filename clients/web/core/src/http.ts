import type { TokenPair } from "./types.js";

export class CoCoApiError extends Error {
  constructor(public readonly status: number, message: string, public readonly body?: unknown,) {
    super(message);
    this.name = "CoCoApiError";
  }
}

export interface TokenStorage {
  getTokens(): TokenPair | null;
  setTokens(tokens: TokenPair): void;
  clear(): void;
}

export class MemoryTokenStorage implements TokenStorage {
  private tokens: TokenPair | null = null;
  getTokens(): TokenPair | null {
    return this.tokens;
  }
  setTokens(tokens: TokenPair): void {
    this.tokens = tokens;
  }
  clear(): void {
    this.tokens = null;
  }
}

export class WebTokenStorage implements TokenStorage {
  constructor(private readonly key = "coco_tokens", private readonly backing: Storage = globalThis.localStorage,) { }

  getTokens(): TokenPair | null {
    const raw = this.backing.getItem(this.key);
    if (!raw) return null;
    try {
      return JSON.parse(raw) as TokenPair;
    } catch {
      return null;
    }
  }

  setTokens(tokens: TokenPair): void {
    this.backing.setItem(this.key, JSON.stringify(tokens));
  }

  clear(): void {
    this.backing.removeItem(this.key);
  }
}

export interface HttpClientOptions {
  /** Absolute URL (e.g. "https://host/coco") or browser-relative path (e.g. "/coco"). */
  baseUrl: string;
  storage?: TokenStorage;
  fetch?: typeof globalThis.fetch;
  onAuthExpired?: () => void;
}

export interface RequestOptions {
  body?: unknown;
  query?: Record<string, string | undefined>;
  auth?: boolean;
  signal?: AbortSignal;
}

export class HttpClient {
  readonly baseUrl: string;
  readonly storage: TokenStorage;
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly authExpiredListeners = new Set<() => void>();
  private readonly tokensRefreshedListeners = new Set<(tokens: TokenPair) => void>();
  private refreshInFlight: Promise<TokenPair> | null = null;

  constructor(options: HttpClientOptions) {
    this.baseUrl = resolveBaseUrl(options.baseUrl);
    this.storage = options.storage ?? new MemoryTokenStorage();
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    if (options.onAuthExpired) {
      this.authExpiredListeners.add(options.onAuthExpired);
    }
  }

  onAuthExpired(listener: () => void): () => void {
    this.authExpiredListeners.add(listener);
    return () => {
      this.authExpiredListeners.delete(listener);
    };
  }

  onTokensRefreshed(listener: (tokens: TokenPair) => void): () => void {
    this.tokensRefreshedListeners.add(listener);
    return () => {
      this.tokensRefreshedListeners.delete(listener);
    };
  }

  async request<T = void>(method: string, path: string, options: RequestOptions = {},): Promise<T> {
    const auth = options.auth ?? true;
    const usedToken = auth ? this.storage.getTokens()?.access_token : undefined;
    const res = await this.send(method, path, options, auth);

    if (res.status === 401 && auth) {
      const current = this.storage.getTokens();
      if (current?.refresh_token) {
        void res.body?.cancel().catch(() => { });
        if (current.access_token === usedToken) {
          await this.refresh();
        }
        const retry = await this.send(method, path, options, true);
        return parseResponse<T>(retry);
      }
    }

    return parseResponse<T>(res);
  }

  /** Single-flight token refresh shared by HTTP retries and WebSocket reconnects. */
  async refresh(): Promise<TokenPair> {
    if (this.refreshInFlight) return this.refreshInFlight;

    const refreshToken = this.storage.getTokens()?.refresh_token;
    if (!refreshToken) {
      throw new CoCoApiError(401, "No refresh token available");
    }

    this.refreshInFlight = (async () => {
      try {
        const tokens = await this.request<TokenPair>("POST", "/auth/refresh", {
          body: { refresh_token: refreshToken },
          auth: false,
        });
        this.storage.setTokens(tokens);
        for (const fn of this.tokensRefreshedListeners) fn(tokens);
        return tokens;
      } catch (err) {
        if (err instanceof CoCoApiError && (err.status === 401 || err.status === 403)) {
          this.storage.clear();
          for (const fn of this.authExpiredListeners) fn();
        }
        throw err;
      }
    })();

    try {
      return await this.refreshInFlight;
    } finally {
      this.refreshInFlight = null;
    }
  }

  private send(method: string, path: string, options: RequestOptions, auth: boolean,): Promise<Response> {
    const url = new URL(`${this.baseUrl}${path}`);
    if (options.query) {
      for (const [k, v] of Object.entries(options.query)) {
        if (v !== undefined) url.searchParams.set(k, v);
      }
    }

    const headers = new Headers();
    if (options.body !== undefined) {
      headers.set("Content-Type", "application/json");
    }
    if (auth) {
      const token = this.storage.getTokens()?.access_token;
      if (token) headers.set("Authorization", `Bearer ${token}`);
    }

    return this.fetchImpl(url, {
      method,
      headers,
      body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
      signal: options.signal,
    });
  }
}

function resolveBaseUrl(raw: string): string {
  const trimmed = raw.replace(/\/+$/, "");
  if (/^https?:\/\//i.test(trimmed)) return trimmed;
  if (typeof globalThis.location !== "undefined") {
    if (!trimmed) return globalThis.location.origin;
    const prefix = trimmed.startsWith("/") ? "" : "/";
    return `${globalThis.location.origin}${prefix}${trimmed}`;
  }
  return trimmed;
}

async function parseResponse<T>(res: Response): Promise<T> {
  if (!res.ok) throw await toApiError(res);
  if (res.status === 204) return undefined as T;
  const text = await res.text();
  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

async function toApiError(res: Response): Promise<CoCoApiError> {
  const text = await res.text().catch(() => "");
  let body: unknown = text || undefined;
  let message = `HTTP ${res.status} ${res.statusText}`.trim();
  if (text) {
    try {
      body = JSON.parse(text);
      if (typeof body === "object" && body !== null && "error" in body) {
        message = String((body as { error: unknown }).error);
      }
    } catch {
      message = text;
    }
  }
  return new CoCoApiError(res.status, message, body);
}