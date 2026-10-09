import { LoggerConfig, LogPayload, LogType } from "../types/index.js";
import { OMLTransport } from "../utils/index.js";

export function createLogger(config: LoggerConfig) {
  const transport = new OMLTransport(config);
  const send = async (payload: LogPayload) => {
    const {
      type = "info",
      message,
      importance,
      subsystem,
      operation,
      service,
      track,
      security,
      metrics,
      timestamps,
      appName,
      enviornment,
    } = payload;
    const finalPayload: LogPayload = {
      type,
      message,
      importance,
      subsystem,
      operation,
      service,
      track,
      metrics,
      timestamps,
      appName: appName || config.appName || "default",
      enviornment:
        enviornment ||
        config.enviornment ||
        process.env.NODE_ENV ||
        "development",
    };
    await transport.send(finalPayload);
  };
  const createTypeMethod =
    (type: LogType) => (payload: Omit<LogPayload, "type">) =>
      send({ ...payload, type });
  return {
    send,
    info: createTypeMethod("info"),
    error: createTypeMethod("error"),
    metric: createTypeMethod("metric"),
    audit: createTypeMethod("audit"),
    warning: createTypeMethod("warning"),
    // get: (filters?: Record<string, any>) => transport.get(filters),
    // stream: (filters?: Record<string, any>) => transport.get(filters),
  };
}
