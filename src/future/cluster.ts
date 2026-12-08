/**
 * Clusters — transport, authentication, and policies for remote actors.
 * Declare once with `createCluster` and bind to a supervisor, group, or actor.
 * @module cluster
 */

import { createServer } from "node:http";
import { createHmac, timingSafeEqual } from "node:crypto";
import { Server as SocketServer } from "socket.io";
import type { Socket as ServerSocket } from "socket.io";
import { io as ioClient } from "socket.io-client";
import type { Socket as ClientSocket } from "socket.io-client";
import { Ok } from "slang-ts";
import type {
  ActorAddress,
  ClusterConfig,
  ClusterRuntime,
  ClusterTransportConfig,
  FutureError,
  FutureErrorCategory,
  FutureResult,
  NormalizedClusterConfig,
  RemoteActorAddress,
  RemoteEnvelope,
} from "./types";
import { actorErr, actorFail, actorOk, toFutureError } from "./errors";
import {
  DEFAULT_MAX_MESSAGE_BYTES,
  DEFAULT_REQUEST_TIMEOUT_MS,
  RECEIVER_REQUEST_TIMEOUT_MS,
  clampRequestTimeout,
  createRateLimiter,
  createRemoteEnvelope,
  createReplyEnvelope,
  createReplayCache,
  envelopeByteSize,
  toInboundOutcome,
  toRequestOutcome,
  validateInboundEnvelope,
  validateReplyEnvelope,
} from "./envelope";
import type { InboundOutcome, RequestOutcome } from "./envelope";

const CLUSTER_PATH = "/future";
const SEND_PATH = "/future/send";
const DEFAULT_CONNECT_TIMEOUT_MS = 5000;
const DEFAULT_SEND_TIMEOUT_MS = 5000;
const REPLAY_WINDOW_MS = 60_000;

type InboundRequestHandler = (
  envelope: RemoteEnvelope,
  reply: (data?: unknown) => void,
  fail: (error: FutureError) => void,
) => (() => void) | void;

type Transport = {
  readonly send: (envelope: RemoteEnvelope) => Promise<FutureResult<void>>;
  readonly request: (envelope: RemoteEnvelope) => Promise<FutureResult<unknown>>;
  readonly close: () => Promise<void>;
  readonly ready: () => Promise<{ readonly port?: number }>;
};

type TransportParams = {
  readonly config: NormalizedClusterConfig;
  readonly clusterName: string;
  readonly secret: string;
  readonly maxMessageBytes: number;
  readonly onRaw: (raw: unknown) => InboundOutcome;
  readonly onRequest: (raw: unknown) => Promise<RequestOutcome>;
  readonly getLocalNode: () => string | null;
};

function normalizeClusterConfig(raw: ClusterConfig): NormalizedClusterConfig {
  const secret = raw.secret ?? raw.auth?.secret ?? "";
  let transport: ClusterTransportConfig;
  if (typeof raw.transport === "string") {
    transport = {
      type: raw.transport,
      ...(raw.listen ? { listen: raw.listen } : {}),
      ...(raw.peers ? { peers: raw.peers } : {}),
    };
  } else {
    transport = {
      ...raw.transport,
      ...(raw.transport.listen === undefined && raw.listen ? { listen: raw.listen } : {}),
      ...(raw.transport.peers === undefined && raw.peers ? { peers: raw.peers } : {}),
    };
  }
  return {
    name: raw.name,
    transport,
    auth: { secret },
    ...(raw.policies ? { policies: raw.policies } : {}),
  };
}

function validateConfig(config: NormalizedClusterConfig): void {
  if (typeof config.name !== "string" || config.name.length === 0) {
    throw new Error("Cluster: name is required");
  }
  if (typeof config.auth?.secret !== "string" || config.auth.secret.length === 0) {
    throw new Error("Cluster: secret (or auth.secret) is required");
  }
  if (Buffer.byteLength(config.auth.secret) < 16) {
    throw new Error("Cluster: secret must be at least 16 bytes (32+ recommended)");
  }
  const transport = config.transport;
  if (transport.type !== "socket" && transport.type !== "http") {
    throw new Error(`Cluster: unknown transport type: ${String((transport as { type?: string }).type)}`);
  }
  if (transport.listen) {
    const { port } = transport.listen;
    if (!Number.isInteger(port) || port < 0 || port > 65535) {
      throw new Error(`Cluster: invalid listen port: ${String(port)}`);
    }
  }
  const maxMessageBytes = config.policies?.maxMessageBytes;
  if (maxMessageBytes !== undefined && (!Number.isFinite(maxMessageBytes) || maxMessageBytes <= 0)) {
    throw new Error(`Cluster: invalid maxMessageBytes: ${String(maxMessageBytes)}`);
  }
  const rate = config.policies?.rateLimit;
  if (rate && (!Number.isFinite(rate.perSecond) || rate.perSecond <= 0 || !Number.isFinite(rate.burst) || rate.burst <= 0)) {
    throw new Error("Cluster: invalid rateLimit policy");
  }
}

function safeEqualHex(expected: string, received: string): boolean {
  const a = Buffer.from(expected, "hex");
  let b: Buffer;
  try {
    b = Buffer.from(received, "hex");
  } catch {
    return false;
  }
  return a.length === b.length && timingSafeEqual(a, b);
}

function statusForCategory(category: FutureErrorCategory): number {
  if (category === "AUTH_FAILED" || category === "CLUSTER_MISMATCH") return 403;
  if (category === "UNKNOWN_ADDRESS" || category === "ACTOR_STOPPED") return 404;
  if (category === "RATE_LIMITED") return 429;
  if (category === "DELIVERY_FAILED") return 413;
  if (category === "SEND_TIMEOUT") return 504;
  return 500;
}

function createSocketIOTransport(params: TransportParams): Transport {
  const { config, clusterName, secret, maxMessageBytes, onRaw, onRequest, getLocalNode } = params;
  const transportConfig = config.transport;
  const peers = transportConfig.peers ?? {};

  const httpServer = createServer();
  const ioServer = new SocketServer(httpServer, {
    path: CLUSTER_PATH,
    serveClient: false,
    maxHttpBufferSize: maxMessageBytes,
  });

  const connections = new Map<string, ServerSocket | ClientSocket>();
  const pendingDials = new Map<string, Promise<FutureResult<void>>>();
  let listeningPort: number | undefined;
  const readyDeferred: {
    resolve: (() => void) | null;
    reject: ((error: Error) => void) | null;
  } = { resolve: null, reject: null };
  const readyPromise = new Promise<void>((resolve, reject) => {
    readyDeferred.resolve = resolve;
    readyDeferred.reject = reject;
  });
  readyPromise.catch(() => {});

  ioServer.use((socket, next) => {
    const auth = socket.handshake.auth as Record<string, unknown>;
    const node = auth.node;
    const token = auth.token;
    const cluster = auth.cluster;
    if (cluster !== clusterName || typeof node !== "string" || typeof token !== "string") {
      next(new Error("cluster_auth_failed"));
      return;
    }
    const expected = createHmac("sha256", secret).update(`${clusterName}:${node}`).digest("hex");
    if (!safeEqualHex(expected, token)) {
      next(new Error("cluster_auth_failed"));
      return;
    }
    next();
  });

  ioServer.on("connection", (socket) => {
    const peer = socket.handshake.auth.node as string;
    connections.set(peer, socket);
    socket.on("send", (raw: unknown) => onRaw(raw));
    socket.on("request", async (raw: unknown, ack: (response: unknown) => void) => {
      const outcome = await onRequest(raw);
      ack(outcome.ok ? outcome.reply : { error: { category: outcome.category, message: outcome.message } });
    });
    socket.on("disconnect", () => {
      if (connections.get(peer) === socket) connections.delete(peer);
    });
  });

  httpServer.on("error", (error) => {
    const reject = readyDeferred.reject;
    readyDeferred.reject = null;
    reject?.(error instanceof Error ? error : new Error(String(error)));
  });

  if (transportConfig.listen) {
    httpServer.listen(
      transportConfig.listen.port,
      transportConfig.listen.host ?? "127.0.0.1",
      () => {
        const address = httpServer.address();
        if (address && typeof address === "object") listeningPort = address.port;
        const resolve = readyDeferred.resolve;
        readyDeferred.resolve = null;
        resolve?.();
      },
    );
  } else {
    const resolve = readyDeferred.resolve;
    readyDeferred.resolve = null;
    resolve?.();
  }

  function handshakeAuth(): { cluster: string; node: string; token: string } {
    const node = getLocalNode();
    if (!node) throw new Error(`Cluster ${clusterName} has no bound node`);
    const token = createHmac("sha256", secret).update(`${clusterName}:${node}`).digest("hex");
    return { cluster: clusterName, node, token };
  }

  function dial(node: string): Promise<FutureResult<void>> {
    const existing = pendingDials.get(node);
    if (existing) return existing;

    const url = peers[node];
    if (!url) {
      return Promise.resolve(actorErr("UNKNOWN_NODE", `No peer configured for node ${node}`));
    }

    const dialPromise = new Promise<FutureResult<void>>((resolve) => {
      let settled = false;
      const socket = ioClient(url, {
        path: CLUSTER_PATH,
        transports: ["websocket"],
        reconnection: true,
        auth: handshakeAuth(),
      });

      const finish = (result: FutureResult<void>): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        pendingDials.delete(node);
        resolve(result);
      };

      const timer = setTimeout(() => {
        finish(actorErr("TRANSPORT_FAILED", `Timed out connecting to node ${node}`));
        socket.close();
      }, DEFAULT_CONNECT_TIMEOUT_MS);

      socket.on("connect", () => {
        connections.set(node, socket);
        finish(actorOk());
      });
      socket.on("connect_error", (error: Error) => {
        const category: FutureErrorCategory = error.message.includes("cluster_auth_failed")
          ? "AUTH_FAILED"
          : "TRANSPORT_FAILED";
        finish(actorErr(category, `Could not connect to node ${node}: ${error.message}`));
        socket.close();
      });
      socket.on("send", (raw: unknown) => onRaw(raw));
      socket.on("request", async (raw: unknown, ack: (response: unknown) => void) => {
        const outcome = await onRequest(raw);
        ack(outcome.ok ? outcome.reply : { error: { category: outcome.category, message: outcome.message } });
      });
      socket.on("disconnect", () => {
        if (connections.get(node) === socket) connections.delete(node);
      });
    });

    pendingDials.set(node, dialPromise);
    return dialPromise;
  }

  type Connection =
    | { readonly socket: ServerSocket | ClientSocket }
    | { readonly error: FutureError };

  async function connect(node: string): Promise<Connection> {
    const existing = connections.get(node);
    if (existing && existing.connected) return { socket: existing };

    const dialed = await dial(node);
    if (dialed.isErr) {
      return { error: toFutureError(dialed) };
    }

    const socket = connections.get(node);
    if (!socket || !socket.connected) {
      return { error: { category: "TRANSPORT_FAILED", message: `Not connected to node ${node}` } };
    }
    return { socket };
  }

  async function send(envelope: RemoteEnvelope): Promise<FutureResult<void>> {
    const linked = await connect(envelope.to.node);
    if ("error" in linked) return actorErr(linked.error.category, linked.error.message);
    linked.socket.emit("send", envelope);
    return actorOk();
  }

  async function request(envelope: RemoteEnvelope): Promise<FutureResult<unknown>> {
    const node = envelope.to.node;
    const linked = await connect(node);
    if ("error" in linked) return actorFail<unknown>(linked.error.category, linked.error.message);
    const socket = linked.socket;

    const timeoutMs = clampRequestTimeout(envelope.timeoutMs, DEFAULT_REQUEST_TIMEOUT_MS) + 1000;
    return new Promise<FutureResult<unknown>>((resolve) => {
      socket.timeout(timeoutMs).emit("request", envelope, (error: Error | null, response: unknown) => {
        if (error) {
          resolve(actorFail<unknown>("SEND_TIMEOUT", `Timed out waiting for node ${node}`));
          return;
        }
        if (response && typeof response === "object" && "error" in response) {
          const failure = (response as { error: FutureError }).error;
          resolve(actorFail<unknown>(failure.category, failure.message));
          return;
        }
        resolve(Ok(response) as FutureResult<unknown>);
      });
    });
  }

  async function close(): Promise<void> {
    for (const socket of connections.values()) {
      socket.disconnect();
      if ("close" in socket && typeof socket.close === "function") {
        socket.close();
      }
    }
    connections.clear();
    pendingDials.clear();
    ioServer.disconnectSockets(true);
    httpServer.closeAllConnections?.();
    await new Promise<void>((resolve) => {
      ioServer.close(() => resolve());
    });
    if (httpServer.listening) {
      await new Promise<void>((resolve) => {
        httpServer.close(() => resolve());
      });
    }
  }

  return {
    send,
    request,
    close,
    ready: async () => {
      await readyPromise;
      return { port: listeningPort };
    },
  };
}

function createHttpTransport(params: TransportParams): Transport {
  const { config, maxMessageBytes, onRaw, onRequest } = params;
  const transportConfig = config.transport;
  const peers = transportConfig.peers ?? {};

  let server: ReturnType<typeof createServer> | null = null;
  let readyPromise: Promise<{ readonly port?: number }> = Promise.resolve({});

  if (transportConfig.listen) {
    const listen = transportConfig.listen;
    const host = listen.host ?? "127.0.0.1";

    server = createServer((req, res) => {
      const rawUrl = req.url ?? "/";
      const pathname = rawUrl.split("?")[0];
      if (pathname !== SEND_PATH) {
        res.writeHead(404);
        res.end("not found");
        return;
      }
      if (req.method !== "POST") {
        res.writeHead(405);
        res.end("method not allowed");
        return;
      }

      const declared = Number(req.headers["content-length"] ?? "0");
      if (Number.isFinite(declared) && declared > maxMessageBytes) {
        res.writeHead(413);
        res.end("too large");
        req.resume();
        return;
      }

      const chunks: Buffer[] = [];
      let totalBytes = 0;
      let rejectedTooLarge = false;

      req.on("data", (chunk: Buffer | string) => {
        if (rejectedTooLarge) return;
        const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
        totalBytes += buf.byteLength;
        if (totalBytes > maxMessageBytes) {
          rejectedTooLarge = true;
          res.writeHead(413);
          res.end("too large");
          req.resume();
          return;
        }
        chunks.push(buf);
      });

      req.on("end", () => {
        if (rejectedTooLarge) return;
        const body = Buffer.concat(chunks).toString("utf8");
        let raw: unknown;
        try {
          raw = JSON.parse(body);
        } catch {
          res.writeHead(400);
          res.end("bad json");
          return;
        }

        const headers = { "content-type": "application/json" };

        if ((raw as { readonly kind?: unknown }).kind === "request") {
          void onRequest(raw).then((requestOutcome) => {
            if (requestOutcome.ok) {
              res.writeHead(200, headers);
              res.end(JSON.stringify(requestOutcome.reply));
              return;
            }
            res.writeHead(statusForCategory(requestOutcome.category), headers);
            res.end(JSON.stringify({ error: { category: requestOutcome.category, message: requestOutcome.message } }));
          });
          return;
        }

        const outcome = onRaw(raw);
        if (outcome.ok) {
          res.writeHead(202);
          res.end();
          return;
        }
        res.writeHead(statusForCategory(outcome.category));
        res.end(outcome.message);
      });
    });

    readyPromise = new Promise<{ readonly port?: number }>((resolve, reject) => {
      server!.once("error", reject);
      server!.listen(listen.port, host, () => {
        const addr = server!.address();
        const actualPort = typeof addr === "object" && addr ? addr.port : listen.port;
        resolve({ port: actualPort });
      });
    });
  }

  async function send(envelope: RemoteEnvelope): Promise<FutureResult<void>> {
    const node = envelope.to.node;
    const base = peers[node];
    if (!base) return actorErr("UNKNOWN_NODE", `No peer configured for node ${node}`);

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), DEFAULT_SEND_TIMEOUT_MS);
    try {
      const response = await fetch(`${base.replace(/\/$/, "")}${SEND_PATH}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(envelope),
        signal: controller.signal,
      });
      if (response.ok) return actorOk();
      if (response.status === 401 || response.status === 403) {
        return actorErr("AUTH_FAILED", `Peer rejected message (${response.status})`);
      }
      if (response.status === 413) {
        return actorErr("DELIVERY_FAILED", "Peer rejected oversized message");
      }
      if (response.status === 429) {
        return actorErr("RATE_LIMITED", "Peer rate-limited the message");
      }
      return actorErr("TRANSPORT_FAILED", `Peer responded with status ${response.status}`);
    } catch (error) {
      if (controller.signal.aborted) return actorErr("SEND_TIMEOUT", `Timed out sending to node ${node}`);
      const message = error instanceof Error ? error.message : String(error);
      return actorErr("TRANSPORT_FAILED", `Could not reach node ${node}: ${message}`);
    } finally {
      clearTimeout(timer);
    }
  }

  async function request(envelope: RemoteEnvelope): Promise<FutureResult<unknown>> {
    const node = envelope.to.node;
    const base = peers[node];
    if (!base) return actorFail<unknown>("UNKNOWN_NODE", `No peer configured for node ${node}`);

    const timeoutMs = clampRequestTimeout(envelope.timeoutMs, DEFAULT_REQUEST_TIMEOUT_MS) + 1000;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const response = await fetch(`${base.replace(/\/$/, "")}${SEND_PATH}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(envelope),
        signal: controller.signal,
      });
      if (response.status === 504) {
        return actorFail<unknown>("SEND_TIMEOUT", `Timed out waiting for node ${node}`);
      }
      if (!response.ok) {
        if (response.status === 401 || response.status === 403) {
          return actorFail<unknown>("AUTH_FAILED", `Peer rejected message (${response.status})`);
        }
        if (response.status === 429) {
          return actorFail<unknown>("RATE_LIMITED", "Peer rate-limited the message");
        }
        if (response.status === 413) {
          return actorFail<unknown>("DELIVERY_FAILED", "Peer rejected oversized message");
        }
        return actorFail<unknown>("TRANSPORT_FAILED", `Peer responded with status ${response.status}`);
      }
      const raw = await response.json().catch(() => null);
      if (raw === null) return actorFail<unknown>("DELIVERY_FAILED", "Peer returned an invalid response");
      if (typeof raw === "object" && raw !== null && "error" in raw) {
        const failure = (raw as { error: FutureError }).error;
        return actorFail<unknown>(failure.category, failure.message);
      }
      return Ok(raw) as FutureResult<unknown>;
    } catch (error) {
      if (controller.signal.aborted) return actorFail<unknown>("SEND_TIMEOUT", `Timed out waiting for node ${node}`);
      const message = error instanceof Error ? error.message : String(error);
      return actorFail<unknown>("TRANSPORT_FAILED", `Could not reach node ${node}: ${message}`);
    } finally {
      clearTimeout(timer);
    }
  }

  async function close(): Promise<void> {
    if (server) {
      const closing = server;
      server = null;
      await new Promise<void>((resolve) => {
        closing.closeAllConnections?.();
        closing.close(() => resolve());
      });
    }
  }

  return {
    send,
    request,
    close,
    ready: () => readyPromise,
  };
}

/**
 * Declare transport, authentication, and policies once; bind the result to a
 * supervisor, a supervision group, or an individual actor. Node-scoped.
 *
 * @example
 * const compute = createCluster({
 *   name: "compute",
 *   transport: { type: "socket", listen: { port: 4700 } },
 *   auth: { secret: clusterSecret },
 * });
 * const supervisor = createSupervisor({ node: "node-a", cluster: compute });
 */
export function createCluster(rawConfig: ClusterConfig): ClusterRuntime {
  const config = normalizeClusterConfig(rawConfig);
  validateConfig(config);

  const clusterName = config.name;
  const secret = config.auth.secret;
  const maxMessageBytes = config.policies?.maxMessageBytes ?? DEFAULT_MAX_MESSAGE_BYTES;
  const replay = createReplayCache({ windowMs: REPLAY_WINDOW_MS });
  const limiter = config.policies?.rateLimit ? createRateLimiter(config.policies.rateLimit) : null;
  const allowActors = config.policies?.allowActors;

  const listeners = new Set<(envelope: RemoteEnvelope) => void>();
  const requestHandlers = new Set<InboundRequestHandler>();
  let transport: Transport | null = null;
  let localNode: string | null = null;
  let refs = 0;
  let closed = false;

  function processRaw(raw: unknown): InboundOutcome {
    if (closed) return { ok: false, category: "TRANSPORT_FAILED", message: "Cluster is closed" };
    if (!localNode) return { ok: false, category: "UNKNOWN_ADDRESS", message: "Cluster has no bound node" };

    const result = validateInboundEnvelope({
      raw,
      secret,
      clusterName,
      localNode,
      maxMessageBytes,
      replay,
      allowActors,
      expectKind: "send",
    });
    if (result.isErr) return toInboundOutcome(result);

    const envelope = result.value;
    if (limiter && !limiter(envelope.from.node)) {
      return { ok: false, category: "RATE_LIMITED", message: `Rate limit exceeded for node ${envelope.from.node}` };
    }

    for (const fn of listeners) fn(envelope);
    return { ok: true };
  }

  async function processRequest(raw: unknown): Promise<RequestOutcome> {
    if (closed) return { ok: false, category: "TRANSPORT_FAILED", message: "Cluster is closed" };
    if (!localNode) return { ok: false, category: "UNKNOWN_ADDRESS", message: "Cluster has no bound node" };

    const result = validateInboundEnvelope({
      raw,
      secret,
      clusterName,
      localNode,
      maxMessageBytes,
      replay,
      allowActors,
      expectKind: "request",
    });
    if (result.isErr) return toRequestOutcome(result);

    const envelope = result.value;
    if (limiter && !limiter(envelope.from.node)) {
      return { ok: false, category: "RATE_LIMITED", message: `Rate limit exceeded for node ${envelope.from.node}` };
    }

    const handler = requestHandlers.values().next().value as InboundRequestHandler | undefined;
    if (!handler) {
      return { ok: false, category: "UNKNOWN_ADDRESS", message: "Cluster has no internal handler" };
    }

    const timeoutMs = clampRequestTimeout(envelope.timeoutMs, RECEIVER_REQUEST_TIMEOUT_MS);
    return new Promise<RequestOutcome>((resolve) => {
      let settled = false;
      let cleanup: (() => void) | void;
      let timer: ReturnType<typeof setTimeout> | undefined;

      const finish = (outcome: RequestOutcome): void => {
        if (settled) return;
        settled = true;
        if (timer) clearTimeout(timer);
        if (typeof cleanup === "function") cleanup();
        resolve(outcome);
      };

      timer = setTimeout(() => {
        finish({ ok: false, category: "SEND_TIMEOUT", message: `Timed out waiting for response: ${envelope.id}` });
      }, timeoutMs);

      try {
        cleanup = handler(
          envelope,
          (data) => finish({
            ok: true,
            reply: createReplyEnvelope({ secret, request: envelope, from: envelope.to, data }),
          }),
          (error) => finish({ ok: false, category: error.category, message: error.message }),
        );
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        finish({ ok: false, category: "DELIVERY_FAILED", message });
      }
    });
  }

  function ensureTransport(): Transport {
    if (!transport) {
      const params: TransportParams = {
        config,
        clusterName,
        secret,
        maxMessageBytes,
        onRaw: processRaw,
        onRequest: processRequest,
        getLocalNode: () => localNode,
      };
      transport = config.transport.type === "socket"
        ? createSocketIOTransport(params)
        : createHttpTransport(params);
    }
    return transport;
  }

  async function sendDirected(params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
  }): Promise<FutureResult<void>> {
    if (closed) return actorErr("TRANSPORT_FAILED", "Cluster is closed");
    if (!localNode) return actorErr("UNKNOWN_ADDRESS", "Cluster has no bound node");

    const { from, to, msg, data } = params;
    if (from.cluster !== clusterName || to.cluster !== clusterName) {
      return actorErr("CLUSTER_MISMATCH", `Both endpoints must belong to cluster ${clusterName}`);
    }

    const remoteFrom: RemoteActorAddress = { cluster: from.cluster, node: from.node, actor: from.actor };
    const remoteTo: RemoteActorAddress = { cluster: to.cluster, node: to.node, actor: to.actor };

    let envelope: RemoteEnvelope;
    try {
      envelope = createRemoteEnvelope({ secret, from: remoteFrom, to: remoteTo, msg, data });
    } catch {
      return actorErr("DELIVERY_FAILED", "Message data is not JSON-serializable");
    }

    const size = envelopeByteSize(envelope);
    if (size === null) return actorErr("DELIVERY_FAILED", "Message data is not JSON-serializable");
    if (size > maxMessageBytes) {
      return actorErr("DELIVERY_FAILED", `Message exceeds ${maxMessageBytes} bytes`);
    }

    return ensureTransport().send(envelope);
  }

  async function requestDirected(params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
    readonly timeoutMs: number;
  }): Promise<FutureResult<RemoteEnvelope>> {
    if (closed) return actorFail<RemoteEnvelope>("TRANSPORT_FAILED", "Cluster is closed");
    if (!localNode) return actorFail<RemoteEnvelope>("UNKNOWN_ADDRESS", "Cluster has no bound node");

    const { from, to, msg, data, timeoutMs } = params;
    if (from.cluster !== clusterName || to.cluster !== clusterName) {
      return actorFail<RemoteEnvelope>("CLUSTER_MISMATCH", `Both endpoints must belong to cluster ${clusterName}`);
    }

    const remoteFrom: RemoteActorAddress = { cluster: from.cluster, node: from.node, actor: from.actor };
    const remoteTo: RemoteActorAddress = { cluster: to.cluster, node: to.node, actor: to.actor };
    const clamped = clampRequestTimeout(timeoutMs, DEFAULT_REQUEST_TIMEOUT_MS);

    let envelope: RemoteEnvelope;
    try {
      envelope = createRemoteEnvelope({
        secret,
        from: remoteFrom,
        to: remoteTo,
        msg,
        data,
        kind: "request",
        timeoutMs: clamped,
      });
    } catch {
      return actorFail<RemoteEnvelope>("DELIVERY_FAILED", "Payload is not JSON-serializable");
    }

    const size = envelopeByteSize(envelope);
    if (size === null) return actorFail<RemoteEnvelope>("DELIVERY_FAILED", "Payload is not JSON-serializable");
    if (size > maxMessageBytes) {
      return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Payload exceeds ${maxMessageBytes} bytes`);
    }

    const response = await ensureTransport().request(envelope);
    if (response.isErr) {
      const err = toFutureError(response);
      return actorFail<RemoteEnvelope>(err.category, err.message);
    }
    return validateReplyEnvelope({
      raw: response.value,
      secret,
      clusterName,
      localNode,
      request: envelope,
      maxMessageBytes,
    });
  }

  function retain(node: string): void {
    if (closed) throw new Error(`Cluster ${clusterName} is closed`);
    if (!localNode) localNode = node;
    else if (localNode !== node) {
      throw new Error(`Cluster ${clusterName} is already bound to node ${localNode}`);
    }
    refs++;
    ensureTransport();
  }

  async function release(): Promise<void> {
    if (refs > 0) refs--;
    if (refs === 0) await close();
  }

  async function close(): Promise<void> {
    if (closed) return;
    closed = true;
    refs = 0;
    listeners.clear();
    requestHandlers.clear();
    const active = transport;
    transport = null;
    if (active) await active.close();
  }

  return Object.freeze({
    name: clusterName,
    config,
    sendDirected,
    requestDirected,
    onEnvelope: (fn: (envelope: RemoteEnvelope) => void) => {
      listeners.add(fn);
      return () => listeners.delete(fn);
    },
    onRequest: (handler: InboundRequestHandler) => {
      requestHandlers.add(handler);
      return () => requestHandlers.delete(handler);
    },
    retain,
    release,
    ready: async () => ensureTransport().ready(),
    close,
  });
}
