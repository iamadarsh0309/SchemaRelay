import assert from "node:assert/strict";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import * as grpc from "@grpc/grpc-js";
import { loadSync } from "@grpc/proto-loader";
import { initTRPC } from "@trpc/server";
import { createHTTPServer } from "@trpc/server/adapters/standalone";
import { applyWSSHandler } from "@trpc/server/adapters/ws";
import { WebSocketServer } from "ws";
import { z } from "zod";
import { createAdapterServer } from "./server.js";
import { exportManifest } from "./manifest.js";

interface Reply {
  code?: string;
  dataJson?: Buffer;
  results?: Reply[];
  operations?: { id: string }[];
  canonicalSchema?: Buffer;
}

test("tRPC SPI describes, validates, batches, and streams procedures", async () => {
  const t = initTRPC.context<{ requests: number }>().create();
  const schema = z.object({ value: z.string() });
  let requests = 0;
  let mutations = 0;
  const router = t.router({
    echo: t.procedure.input(schema).query(({ input }) => input),
    increment: t.procedure.input(schema).mutation(() => ({ count: ++mutations })),
    events: t.procedure.input(schema).subscription(async function* ({ input }) {
      yield input;
    }),
  });
  const upstream = createHTTPServer({ router, basePath: "/trpc/", createContext: () => ({ requests: ++requests }) });
  upstream.listen(0, "127.0.0.1");
  await once(upstream, "listening");
  const local = upstream.address();
  assert(local && typeof local !== "string");
  const origin = "http://127.0.0.1:" + local.port;
  const wsOrigin = "ws://127.0.0.1:" + local.port;
  const wss = new WebSocketServer({ server: upstream, path: "/events" });
  applyWSSHandler({ wss, router, createContext: () => ({ requests: ++requests }) });
  const oldOrigins = process.env.TRPC_ALLOWED_ORIGINS;
  const oldInsecure = process.env.TRPC_ALLOW_INSECURE;
  process.env.TRPC_ALLOWED_ORIGINS = origin + "," + wsOrigin;
  process.env.TRPC_ALLOW_INSECURE = "1";
  const server = createAdapterServer();
  let client: grpc.Client | undefined;
  try {
    const port = await new Promise<number>((resolve, reject) => server.bindAsync(
      "127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, port) => error ? reject(error) : resolve(port)
    ));
    const proto = fileURLToPath(new URL("../../../api/adapter/v1/adapter.proto", import.meta.url));
    const types = grpc.loadPackageDefinition(loadSync(proto)).gateway as {
      adapter: { v1: { AdapterService: grpc.ServiceClientConstructor } }
    };
    const rpc = new types.adapter.v1.AdapterService("127.0.0.1:" + port, grpc.credentials.createInsecure());
    client = rpc;
    const invoke = (method: string, request: object) => new Promise<Reply>((resolve, reject) => {
      const call = rpc[method] as (
        input: object, options: grpc.CallOptions, cb: (error: grpc.ServiceError | null, reply: Reply) => void
      ) => grpc.ClientUnaryCall;
      call.call(rpc, request, { deadline: Date.now() + 3000 }, (error, reply) => error ? reject(error) : resolve(reply));
    });
    const inputSchema = z.toJSONSchema(schema);
    const serialized = exportManifest([
      { path: "echo", kind: "query", inputSchema },
      { path: "increment", kind: "mutation", inputSchema, upstreamValidation: ["retains application rules"] },
      { path: "events", kind: "subscription", inputSchema },
    ]);
    const parsed = await invoke("describe", { schema: Buffer.from(serialized) });
    const generated = await invoke("generateTools", { canonicalSchema: parsed.canonicalSchema });
    assert.deepEqual(generated.operations?.map(({ id }) => id), ["echo", "increment", "events"]);
    const service = { endpoint: origin + "/trpc" };
    const operation = { path: "echo", method: "query", inputSchema: Buffer.from(JSON.stringify(inputSchema)) };
    const request = { service, operation, argumentsJson: Buffer.from('{"value":"ok"}') };
    assert.equal((await invoke("invoke", { ...request, argumentsJson: Buffer.from("{}") })).code, "INVALID_ARGUMENT");
    const batch = await invoke("invokeBatch", { items: [request, request] });
    assert.deepEqual(batch.results?.map((item) => JSON.parse(item.dataJson!.toString("utf8"))), [{ value: "ok" }, { value: "ok" }]);
    assert.equal(requests, 1);
    const mutation = await invoke("invoke", { ...request, operation: { ...operation, path: "increment", method: "mutation" } });
    assert.deepEqual(JSON.parse(mutation.dataJson!.toString("utf8")), { count: 1 });

    const subscribe = rpc.stream as (options: grpc.CallOptions) => grpc.ClientDuplexStream<object, { message: Reply }>;
    for (const endpoint of [service.endpoint, wsOrigin + "/events"]) {
      const stream = subscribe.call(rpc, { deadline: Date.now() + 5000 });
      stream.write({ open: { ...request, service: { endpoint }, operation: { ...operation, path: "events", method: "subscription" } } });
      const records = [];
      for await (const frame of stream) records.push(frame.message);
      assert.equal(records.length, 1);
      assert.deepEqual(JSON.parse(records[0].dataJson!.toString("utf8")), { value: "ok" });
    }
  } finally {
    if (oldOrigins === undefined) delete process.env.TRPC_ALLOWED_ORIGINS;
    else process.env.TRPC_ALLOWED_ORIGINS = oldOrigins;
    if (oldInsecure === undefined) delete process.env.TRPC_ALLOW_INSECURE;
    else process.env.TRPC_ALLOW_INSECURE = oldInsecure;
    client?.close();
    server.forceShutdown();
    for (const connection of wss.clients) connection.terminate();
    wss.close();
    upstream.closeAllConnections();
    upstream.close();
  }
});
