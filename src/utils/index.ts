import { getEnvConfig } from "../configs/index.js";
import { LoggerConfig, LogPayload } from "../types/index.js";
export interface LogRequestOptions {
  authToken?: string;
}

export interface VerifyWebhookOptions {
  signature: string;
  timestamp: string;
  body: unknown;
}

export class OMLTransport {
  private baseUrl: string;
  private apiKey: string;
  private appName: string | undefined;
  private environment: string | undefined;
  private headers: Record<string, string>;
  private buffer: LogPayload[] = [];
  private timer: NodeJS.Timeout | null = null;
  private readonly flushInterval = 2000;
  private shuttingdown = false;
  private isFlushing = false;

  constructor(private config: LoggerConfig) {
    const envConfig = getEnvConfig();
    this.baseUrl = envConfig.baseUrl.replace(/\/+$/, "");
    this.apiKey = config.apiKey;
    this.appName = config.appName;
    this.environment = config.environment;
    this.headers = {
      "Content-Type": "application/json",
      "x-api-key": this.apiKey,
      ...(this.appName ? { "x-oml-app-name": this.appName } : {}),
      ...(this.environment ? { "x-oml-env": this.environment } : {}),
    };
  }

  async send(payload: LogPayload): Promise<void> {
    if (this.shuttingdown) return;
    this.buffer.push({ ...payload, ingested_at: Date.now() });
    if (!this.timer) {
      this.timer = setTimeout(() => void this.flush(), this.flushInterval);
    }
  }

  async shutdown(): Promise<void> {
    this.shuttingdown = true;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    await this.flush();
  }

  private async flush(): Promise<void> {
    if (this.isFlushing) return;
    this.isFlushing = true;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const batch = this.buffer.splice(0, this.buffer.length);
    try {
      if (batch.length === 0) return;
      const response = await fetch(`${this.baseUrl}/logs/send`, {
        method: "POST",
        headers: this.headers,
        body: JSON.stringify({ logs: batch }),
        keepalive: true,
      });
      if (!response.ok) {
        throw new Error(`OML send failed (${response.status})`);
      }
    } catch (error) {
      this.buffer.unshift(...batch);
      console.error("OML log flush failed:", error);
    } finally {
      this.isFlushing = false;
      if (this.buffer.length > 0 && !this.shuttingdown && !this.timer) {
        this.timer = setTimeout(() => void this.flush(), this.flushInterval);
      }
    }
  }

  async get(filters?: Record<string, unknown>): Promise<unknown> {
    const params = new URLSearchParams();
    for (const [key, value] of Object.entries(filters ?? {})) {
      if (value !== undefined && value !== null) {
        params.set(key, String(value));
      }
    }
    const qs = params.toString();
    const url = `${this.baseUrl}/logs${qs ? `?${qs}` : ""}`;
    const headers = {
      "x-api-key": this.apiKey,
      ...(this.appName ? { "x-oml-app-name": this.appName } : {}),
      ...(this.environment ? { "x-oml-env": this.environment } : {}),
    };
    const response = await fetch(url, { headers });
    if (!response.ok) {
      const text = await response.text();
      throw new Error(
        `OML get failed (${response.status}): ${text.slice(0, 200)}`,
      );
    }
    return response.json();
  }

  async verifyWebhook({ signature, timestamp, body }: VerifyWebhookOptions) {
    const response = await fetch(`${this.baseUrl}/alerts/verify-webhook`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "x-api-key": this.apiKey,
      },
      body: JSON.stringify({
        signature,
        timestamp,
        body,
      }),
    });
    const result = await response.json();
    if (!response.ok) {
      throw new Error(result.message);
    }
    return result;
  }

  stream(filters?: Record<string, string>): {
    body: ReadableStream<Uint8Array>;
  } {
    const params = new URLSearchParams(filters ?? {});
    const qs = params.toString();
    const url = `${this.baseUrl}/logs/stream${qs ? `?${qs}` : ""}`;
    const headers = {
      "x-api-key": this.apiKey,
      ...(this.appName ? { "x-oml-app-name": this.appName } : {}),
      ...(this.environment ? { "x-oml-env": this.environment } : {}),
    };
    const abortController = new AbortController();
    const body = new ReadableStream<Uint8Array>({
      start: async (controller) => {
        let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
        try {
          const response = await fetch(url, {
            headers,
            signal: abortController.signal,
          });
          if (!response.ok) {
            const text = await response.text();
            throw new Error(
              `OML stream failed (${response.status}): ${text.slice(0, 200)}`,
            );
          }
          if (!response.body)
            throw new Error("OML stream response has no body");
          reader = response.body.getReader();
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (value) controller.enqueue(value);
          }
          controller.close();
        } catch (error) {
          if (!abortController.signal.aborted) controller.error(error);
        } finally {
          reader?.releaseLock();
        }
      },
      async cancel() {
        abortController.abort();
      },
    });
    return { body };
  }
}
