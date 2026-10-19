import { getEnvConfig } from "../configs/index.js";
import { LoggerConfig, LogPayload } from "../types/index.js";
import { randomUUID } from "node:crypto";

export class OMLTransport {
  private baseUrl!: string;
  private apiKey: string;
  private appName: string | undefined;
  private environment: string | undefined;
  private headers!: Record<string, string>;
  private buffer: LogPayload[] = [];
  private timer: NodeJS.Timeout | null = null;
  private flushInterval = 2000;
  private shuttingdown = false;
  private isFlushing = false;
  constructor(private config: LoggerConfig) {
    const envConfig = getEnvConfig();
    this.baseUrl = envConfig.baseUrl;
    this.apiKey = config.apiKey;
    this.appName = config.appName;
    this.environment = config.environment;
    this.headers = {
      "Content-Type": "application/json",
      "x-api-key": config.apiKey,
      ...(config.appName ? { "x-oml-app-name": config.appName } : {}),
      ...(config.environment ? { "x-oml-env": config.environment } : {}),
    };
    this.setupGracefulShutdown();
  }

  async send(payload: LogPayload) {
    if (this.shuttingdown) {
      return;
    }
    this.buffer.push({
      ...payload,
      ingested_at: Date.now(),
    });
    if (!this.timer) {
      this.timer = setTimeout(() => {
        this.flush();
      }, this.flushInterval);
    }
  }

  private setupGracefulShutdown() {
    const shutdownHandler = async (signal?: string) => {
      if (this.shuttingdown) return;
      this.shuttingdown = true;
      try {
        await this.flush();
      } catch (error) {
        console.log(error);
      } finally {
        process.exit(0);
      }
    };
    process.on("beforeExit", () => shutdownHandler("beforeExit"));
    process.on("SIGINT", () => shutdownHandler("SIGINT"));
    process.on("SIGTERM", () => shutdownHandler("SIGTERM"));
  }
  private async flush() {
    if (this.isFlushing) return;
    this.isFlushing = true;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const batch = this.buffer.splice(0, this.buffer.length);
    if (batch.length === 0) {
      this.isFlushing = false;
      return;
    }
    try {
      await fetch(`${this.baseUrl}/logs/send`, {
        method: "POST",
        headers: this.headers,
        body: JSON.stringify({ logs: batch }),
        keepalive: true,
      });
    } catch (error) {
      console.error(error);
    }
    this.isFlushing = false;
  }
  async get(filters?: Record<string, any>) {
    const headers: Record<string, string> = {
      "x-api-key": this.apiKey,
      ...(this.appName ? { "x-oml-app-name": this.appName } : {}),
      ...(this.environment ? { "x-oml-app-name": this.environment } : {}),
      ...(this.environment ? { "x-oml-app-name": this.environment } : {}),
    };
    const qs =
      filters && Object.keys(filters).length > 0
        ? `${new URLSearchParams(filters).toString()}`
        : "";
    const res = await fetch(`${this.baseUrl}/logs${qs}`, { headers });
    if (!res.ok) {
      const text = await res.text();
      throw new Error(`OML got failed  (${res.status}): ${text.slice(0, 200)}`);
    }
    return res.json();
  }
  public stream(filters?: Record<string, string>): {
    body: ReadableStream<Uint8Array>;
  } {
    const qs = new URLSearchParams(filters).toString();
    const url = `${this.baseUrl}/logs/streams?${qs}`;
    const headers: Record<string, string> = {
      "x-api-key": this.apiKey,
      ...(this.appName ? { "x-oml-app-name": this.appName } : {}),
      ...(this.environment ? { "x-oml-app-name": this.environment } : {}),
    };
    const abortController = new AbortController();
    const readble = new ReadableStream<Uint8Array>({
      start: async (controller) => {
        const res = await fetch(url, {
          headers,
          signal: abortController.signal,
        });
        if (!res.body) {
          controller.error(new Error("Upstream stream unavailable"));
          return;
        }
        const reader = res.body.getReader();
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (value) controller.enqueue(value);
          }
          controller.close();
        } catch (error) {
          controller.error(error);
        }
      },
      cancel() {
        abortController.abort();
      },
    });
    return { body: readble };
  }
}
