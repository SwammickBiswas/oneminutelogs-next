import { getEnvConfig } from "../configs/index.js";
import { LoggerConfig, LogPayload } from "../types/index.js";
import { randomUUID } from "node:crypto";

export class OMLTransport {
  private baseUrl!: string;
  private apiKey: string;
  private appName: string | undefined;
  private enviornment: string | undefined;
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
    this.enviornment = config.enviornment;
    this.headers = {
      "Content-Type": "application/json",
      "x-api-key": config.apiKey,
      ...(config.appName ? { "x-oml-app-name": config.appName } : {}),
      ...(config.enviornment ? { "x-oml-env": config.enviornment } : {}),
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
}
