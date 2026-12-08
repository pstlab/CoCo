import type { HttpClient } from "./http.js";
import type { CoCoEvent } from "./types.js";

export type EventListener<E extends CoCoEvent = CoCoEvent> = (event: E) => void;

export interface WebSocketOptions {
  reconnect?: boolean;
  initialDelayMs?: number;
  maxDelayMs?: number;
  onOpen?: () => void;
  onClose?: (ev: CloseEvent) => void;
  onError?: (ev: Event) => void;
}

export class CoCoWebSocket {
  private socket: WebSocket | null = null;
  private shouldReconnect = false;
  private attempt = 0;
  private generation = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private readonly allListeners = new Set<EventListener>();
  private readonly typedListeners = new Map<CoCoEvent["type"], Set<EventListener>>();
  private readonly openListeners = new Set<() => void>();
  private readonly closeListeners = new Set<(ev: CloseEvent) => void>();

  constructor(private readonly http: HttpClient, private readonly options: WebSocketOptions = {}) {
    if (options.onOpen) this.openListeners.add(options.onOpen);
    if (options.onClose) this.closeListeners.add(options.onClose);
  }

  onOpen(listener: () => void): () => void {
    this.openListeners.add(listener);
    return () => { this.openListeners.delete(listener); };
  }

  onClose(listener: (ev: CloseEvent) => void): () => void {
    this.closeListeners.add(listener);
    return () => { this.closeListeners.delete(listener); };
  }

  get isConnected(): boolean {
    return this.socket?.readyState === WebSocket.OPEN;
  }

  connect(): void {
    this.generation += 1;
    this.shouldReconnect = this.options.reconnect ?? true;
    this.attempt = 0;
    this.clearTimer();
    this.socket?.close();
    this.socket = null;
    void this.openSocket(this.generation, false);
  }

  disconnect(): void {
    this.generation += 1;
    this.shouldReconnect = false;
    this.attempt = 0;
    this.clearTimer();
    this.socket?.close();
    this.socket = null;
  }

  onEvent(listener: EventListener): () => void {
    this.allListeners.add(listener);
    return () => {
      this.allListeners.delete(listener);
    };
  }

  on<K extends CoCoEvent["type"]>(type: K, listener: EventListener<Extract<CoCoEvent, { type: K }>>,): () => void {
    let set = this.typedListeners.get(type);
    if (!set) {
      set = new Set();
      this.typedListeners.set(type, set);
    }
    const wrapped = listener as EventListener;
    set.add(wrapped);
    return () => {
      set.delete(wrapped);
    };
  }

  private async openSocket(gen: number, tryRefreshFirst: boolean): Promise<void> {
    if (tryRefreshFirst && this.http.storage.getTokens()?.refresh_token) {
      try {
        await this.http.refresh();
      } catch {
        if (!this.http.storage.getTokens()) {
          this.shouldReconnect = false;
          return;
        }
      }
    }

    if (gen !== this.generation) return;

    const token = this.http.storage.getTokens()?.access_token;
    if (!token) return;

    const wsBase = this.http.baseUrl.replace(/^http/i, "ws");
    const url = `${wsBase}/ws?token=${encodeURIComponent(token)}`;
    const ws = new WebSocket(url);
    this.socket = ws;

    ws.onopen = () => {
      if (gen !== this.generation) {
        ws.close();
        return;
      }
      this.attempt = 0;
      for (const fn of this.openListeners) fn();
    };

    ws.onmessage = (msg) => {
      if (gen !== this.generation || typeof msg.data !== "string") return;
      let event: CoCoEvent;
      try {
        event = JSON.parse(msg.data) as CoCoEvent;
      } catch {
        return;
      }
      for (const fn of this.allListeners) fn(event);
      const typed = this.typedListeners.get(event.type);
      if (typed) for (const fn of typed) fn(event);
    };

    ws.onerror = (ev) => {
      if (gen !== this.generation) return;
      this.options.onError?.(ev);
    };

    ws.onclose = (ev) => {
      if (gen !== this.generation) return;
      this.socket = null;
      for (const fn of this.closeListeners) fn(ev);
      if (this.shouldReconnect) this.scheduleReconnect(gen);
    };
  }

  private scheduleReconnect(gen: number): void {
    const base = this.options.initialDelayMs ?? 1000;
    const max = this.options.maxDelayMs ?? 30_000;
    const delay = Math.min(max, base * 2 ** this.attempt);
    this.attempt += 1;
    this.timer = setTimeout(() => {
      void this.openSocket(gen, true);
    }, delay);
  }

  private clearTimer(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }
}