import { readFileSync } from "node:fs";
import { fileURLToPath, pathToFileURL } from "node:url";
import * as grpc from "@grpc/grpc-js";
import { loadSync } from "@grpc/proto-loader";
import { createTRPCUntypedClient, createWSClient, httpBatchLink, httpSubscriptionLink, wsLink } from "@trpc/client";
import type { AnyTRPCRouter } from "@trpc/server";
import { Ajv2020 } from "ajv/dist/2020.js";
import { EventSource } from "eventsource";
import superjson from "superjson";
import { Agent, fetch as undiciFetch } from "undici";
import WebSocket from "ws";
import { readManifest } from "./manifest.js";

type Request = {
  service: { source: string; endpoint: string; healthPath?: string };
  operation: { path: string; method: "query" | "mutation" | "subscription"; inputSchema: Buffer };
  argumentsJson: Buffer;
  budgetMs?: number;
};
type Response = {
  code?: string;
  status?: number;
  dataJson?: Buffer;
  nativeDetailsJson?: Buffer;
  retryable?: boolean;
};
type Frame = { open?: Request; cancel?: boolean };

const maxMessageBytes = 1_048_576;
const identityTransformer = { serialize: (value: unknown) => value, deserialize: (value: unknown) => value };
const transformer = () => process.env.TRPC_TRANSFORMER === "superjson" ? superjson : identityTransformer;
const schemas = new Map<string, ReturnType<Ajv2020["compile"]>>();
const ajv = new Ajv2020({ strict: false, validateFormats: false });
const protocolFile = process.env.GATEWAY_ADAPTER_PROTO ??
  fileURLToPath(new URL("../../../api/adapter/v1/adapter.proto", import.meta.url));

export function createAdapterServer() {
  const pkg = loadSync(protocolFile, { longs: String });
  const namespace = grpc.loadPackageDefinition(pkg).gateway as { adapter: { v1: { AdapterService: grpc.ServiceClientConstructor } } };
  const server = new grpc.Server({
    "grpc.max_receive_message_length": 4 * maxMessageBytes,
    "grpc.max_send_message_length": 4 * maxMessageBytes,
  });
  server.addService(namespace.adapter.v1.AdapterService.service, {
    capabilities: unary(() => ({ spiVersion: "1", protocols: ["trpc"], shapes: ["unary", "server-stream"], nativeBatch: true })),
    discover: unary(() => ({ services: [] })),
    describe: unary((request: { schema: Buffer }) => {
      const manifest = readManifest(request.schema);
      for (const p of manifest.procedures) validateSchema(encode(p.inputSchema));
      return {
        canonicalSchema: encode(manifest),
        diagnostics: manifest.procedures.flatMap((p) => (p.upstreamValidation ?? []).map((message) => p.path + ": " + message)),
      };
    }),
    generateTools: unary((request: { canonicalSchema: Buffer }) => {
      const manifest = readManifest(request.canonicalSchema);
      return { operations: manifest.procedures.map((p) => ({
        id: p.path,
        path: p.path,
        description: p.description,
        method: p.kind,
        shape: p.kind === "subscription" ? "server-stream" : "unary",
        inputSchema: encode(p.inputSchema),
        outputSchema: p.outputSchema && encode(p.outputSchema),
      })) };
    }),
    invoke: unary((request: Request, signal) => invoke(request, signal)),
    invokeBatch: unary(async (request: { items?: Request[] }, signal) => {
      const items = request.items ?? [];
      if (items.length > 16) throw new Error("batch exceeds maximum size");
      const clients = new Map<string, ReturnType<typeof client>>();
      const results = await Promise.all(items.map((item) => invoke(item, signal, clients)));
      return { results };
    }),
    checkHealth: unary(async (request: { service: Request["service"] }, signal) => {
      try {
        const target = endpoint(request.service.endpoint);
        if (!request.service.healthPath || !/^\/[A-Za-z0-9/_-]*$/.test(request.service.healthPath)) return { ready: false };
        const healthURL = new URL(request.service.healthPath, target);
        if (healthURL.protocol === "wss:") healthURL.protocol = "https:";
        if (healthURL.protocol === "ws:") healthURL.protocol = "http:";
        const response = await safeFetch(healthURL, { signal });
        await response.body?.cancel();
        return { ready: response.ok };
      } catch {
        return { ready: false };
      }
    }),
    stream: (call: grpc.ServerDuplexStream<Frame, { sequence: string; message: Response }>) => {
      const controller = new AbortController();
      let opened = false;
      let subscription: { unsubscribe(): void } | undefined;
      let connection: ReturnType<typeof createWSClient> | undefined;
      let sequence = 0;
      const finish = () => {
        if (controller.signal.aborted) return;
        controller.abort();
        subscription?.unsubscribe();
        void connection?.close();
        call.end();
      };
      const write = (message: Response) => {
        if (controller.signal.aborted) return;
        if (!call.write({ sequence: String(++sequence), message })) finish();
      };
      call.on("cancelled", finish).on("error", finish).on("data", (frame: Frame) => {
        if (frame.cancel) return finish();
        if (opened || !frame.open) {
          write({ code: "INVALID_STREAM_FRAME" });
          return finish();
        }
        opened = true;
        try {
          const request = frame.open;
          if (request.operation.method !== "subscription") throw new Error("subscription required");
          const args = argumentsFor(request);
          const url = endpoint(request.service.endpoint);
          const options = { transformer: transformer(), headers: upstreamHeaders };
          if (url.protocol === "wss:" || url.protocol === "ws:") {
            const ClientSocket = class extends WebSocket {
              constructor(address: string) { super(address, { ...upstreamTLS(), headers: upstreamHeaders(), maxPayload: maxMessageBytes }); }
            };
            connection = createWSClient({ url: url.href, WebSocket: ClientSocket as unknown as typeof globalThis.WebSocket, lazy: { enabled: true, closeMs: 0 } });
          }
          const trpc = createTRPCUntypedClient<AnyTRPCRouter>({
            links: connection ? [wsLink<AnyTRPCRouter>({ client: connection, transformer: transformer() })] :
              [httpSubscriptionLink<AnyTRPCRouter, typeof EventSource>({ url: url.href, ...options, EventSource,
                eventSourceOptions: () => ({ fetch: safeFetch as typeof globalThis.fetch }) })],
          });
          subscription = trpc.subscription(request.operation.path, args, {
            signal: controller.signal,
            onData: (value) => write(encodeResult(value)),
            onError: (error) => { write(remoteError(error)); finish(); },
            onComplete: finish,
          });
        } catch {
          write({ code: "INVALID_SUBSCRIPTION" });
          finish();
        }
      });
    },
  });
  return server;
}

function unary<In, Out>(fn: (input: In, signal: AbortSignal) => Out | Promise<Out>) {
  return (call: grpc.ServerUnaryCall<In, Out>, callback: grpc.sendUnaryData<Out>) => {
    const controller = new AbortController();
    call.once("cancelled", () => controller.abort());
    Promise.resolve().then(() => fn(call.request, controller.signal)).then(
      (value) => callback(null, value),
      () => callback({ code: grpc.status.INVALID_ARGUMENT, message: "Adapter rejected the request" }, null),
    );
  };
}

function endpoint(raw: string): URL {
  const url = new URL(raw);
  const origins = new Set((process.env.TRPC_ALLOWED_ORIGINS ?? "").split(",").map((v) => v.trim()));
  const allowedSchemes = process.env.TRPC_ALLOW_INSECURE === "1" ? ["http:", "https:", "ws:", "wss:"] : ["https:", "wss:"];
  if (!origins.has(url.origin) || url.username || url.password || url.hash || !allowedSchemes.includes(url.protocol)) {
    throw new Error("upstream origin is unavailable");
  }
  return url;
}

function upstreamTLS() {
  const file = (key: string) => process.env[key] ? readFileSync(process.env[key]) : undefined;
  return { ca: file("TRPC_CA"), cert: file("TRPC_CERT"), key: file("TRPC_KEY") };
}

function upstreamHeaders(): Record<string, string> {
  const path = process.env.TRPC_UPSTREAM_TOKEN_FILE;
  return path ? { Authorization: "Bearer " + readFileSync(path, "utf8").trim() } : {};
}

const dispatcher = new Agent({ connect: upstreamTLS(), connections: 64, maxResponseSize: maxMessageBytes });
const safeFetch = (input: string | URL | RequestInfo, init?: RequestInit) =>
  undiciFetch(String(input), { ...(init as Parameters<typeof undiciFetch>[1]), dispatcher, redirect: "error" });

function client(url: URL) {
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error("HTTP endpoint required");
  return createTRPCUntypedClient<AnyTRPCRouter>({ links: [
    httpBatchLink<AnyTRPCRouter>({ url: url.href, headers: upstreamHeaders, transformer: transformer(),
      maxItems: 16, maxURLLength: 8192, fetch: safeFetch as typeof globalThis.fetch }),
  ] });
}

function validateSchema(raw: Buffer) {
  const key = raw.toString("utf8");
  let validate = schemas.get(key);
  if (!validate) {
    validate = ajv.compile(JSON.parse(key));
    if (schemas.size >= 512) schemas.clear();
    schemas.set(key, validate);
  }
  return validate;
}

function argumentsFor(request: Request): unknown {
  if (request.argumentsJson.byteLength > maxMessageBytes || !/^[\w-]+(?:\.[\w-]+)*$/.test(request.operation.path)) {
    throw new Error("invalid procedure input");
  }
  const args: unknown = JSON.parse(request.argumentsJson.toString("utf8"));
  if (!validateSchema(request.operation.inputSchema)(args)) throw new Error("schema validation failed");
  return args;
}

async function invoke(request: Request, signal: AbortSignal, clients = new Map<string, ReturnType<typeof client>>()): Promise<Response> {
  let args: unknown;
  let url: URL;
  try {
    args = argumentsFor(request);
    url = endpoint(request.service.endpoint);
    if (request.operation.method === "subscription") throw new Error("stream required");
  } catch {
    return { code: "INVALID_ARGUMENT" };
  }
  try {
    let trpc = clients.get(url.href);
    if (!trpc) {
      trpc = client(url);
      clients.set(url.href, trpc);
    }
    const timeout = AbortSignal.timeout(Math.max(1, Math.min(request.budgetMs ?? 15_000, 30_000)));
    const options = { signal: AbortSignal.any([signal, timeout]) };
    const method = request.operation.method === "query" ? trpc.query.bind(trpc) : trpc.mutation.bind(trpc);
    return encodeResult(await method(request.operation.path, args, options));
  } catch (error) {
    return remoteError(error);
  }
}

function encode(value: unknown): Buffer {
  const raw = Buffer.from(JSON.stringify(value ?? null));
  if (raw.byteLength > maxMessageBytes * 4) throw new Error("encoded payload exceeds maximum size");
  return raw;
}

function encodeResult(value: unknown): Response {
  try {
    const dataJson = encode(value);
    if (dataJson.byteLength <= maxMessageBytes) return { dataJson };
  } catch {}
  return { code: "RESPONSE_LIMIT" };
}

function remoteError(error: unknown): Response {
  const data = (error as { data?: { code?: string; httpStatus?: number } } | null)?.data;
  const code = typeof data?.code === "string" && /^[A-Z_]+$/.test(data.code) ? data.code : "UPSTREAM_UNAVAILABLE";
  return { code, status: data?.httpStatus, nativeDetailsJson: encode(data?.httpStatus ? { code, httpStatus: data.httpStatus } : null),
    retryable: code === "UPSTREAM_UNAVAILABLE" || code === "TIMEOUT" };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const server = createAdapterServer();
  const credentials = process.env.TRPC_ALLOW_INSECURE === "1" ? grpc.ServerCredentials.createInsecure() :
    grpc.ServerCredentials.createSsl(readFileSync(process.env.ADAPTER_CLIENT_CA ?? ""), [{
      cert_chain: readFileSync(process.env.ADAPTER_CERT ?? ""),
      private_key: readFileSync(process.env.ADAPTER_KEY ?? ""),
    }], true);
  server.bindAsync(process.env.ADAPTER_LISTEN ?? "127.0.0.1:9090", credentials, (error, port) => {
    if (error) throw error;
    console.error(JSON.stringify({ message: "tRPC adapter listening", port }));
  });
  process.once("SIGTERM", () => server.tryShutdown(() => process.exit(0)));
}
