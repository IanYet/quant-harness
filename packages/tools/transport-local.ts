import { QuantError, UdsTransport } from "./transport-uds";
import type { Endpoint, Params } from "./transport-uds";

export class LocalTransport extends UdsTransport {
  override request<T>(endpoint: Endpoint, path: string, args?: Params, method = "GET", body?: unknown): Promise<T> {
    const allowed = endpoint === "runtime"
      ? path === "/v1/market/snapshot" || path.startsWith("/v1/market/rest/")
      : path.startsWith("/v1/market/");
    if (method !== "GET" || !allowed) throw new QuantError("FORBIDDEN", "This operation requires a managed run");
    return super.request<T>(endpoint, path, args, method, body);
  }

  override async *stream<T>(_path: string, _args: Params, _opts?: { signal?: AbortSignal }): AsyncGenerator<T> {
    throw new QuantError("FORBIDDEN", "Streaming subscriptions require a managed run");
  }
}
