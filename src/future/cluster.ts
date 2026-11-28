/**
 * Cluster groups — transport, auth, and policies for remote actors.
 * Declare one on a supervisor, supervision group, or actor. Both transports
 * (Socket.IO, HTTP POST) carry the same zod-validated, HMAC-signed envelope.
 * @module cluster
 */

import { createServer } from "node:http";
import { createHmac, timingSafeEqual } from "node:crypto";
import { Server as SocketServer } from "socket.io";
import type { Socket as ServerSocket } from "socket.io";
import { io as ioClient } from "socket.io-client";
import type { Socket as ClientSocket } from "socket.io-client";
import type {
  ActorAddress,
  ActorErrorCode,
  ActorSendResult,
  ClusterConfig,
  ClusterRuntime,
  RemoteActorAddress,
  RemoteEnvelope,
} from "./types";
import { Ok } from "slang-ts";
import type { Result } from "slang-ts";
import { actorErr, actorFail, actorOk } from "./errors";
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
  fail: (error: { readonly code: ActorErrorCode; readonly message: string }) => void,
) => (() => void) | void;

type Transport = {
  readonly send: (envelope: RemoteEnvelope) => Promise<ActorSendResult>;
  readonly request: (envelope: RemoteEnvelope) => Promise<Result<unknown, ActorErrorCode>>;
  readonly close: () => Promise<void>;
  readonly ready: () => Promise<{ readonly port?: number }>;
};

type TransportParams = {
  readonly config: ClusterConfig;
  readonly clusterName: string;
  readonly secret: string;
  readonly maxMessageBytes: number;
  readonly onRaw: (raw: unknown) => InboundOutcome;
  readonly onRequest: (raw: unknown) => Promise<RequestOutcome>;
  readonly getLocalNode: () => string | null;
};

// ============================================================================
// Config validation
// ============================================================================

function validateConfig(config: ClusterConfig): void {
  if (typeof config.name !== "string" || config.name.length === 0) {
    throw new Error("ClusterGroup: name is required");
  }
  if (typeof config.auth?.secret !== "string" || config.auth.secret.length === 0) {
    throw new Error("ClusterGroup: auth.secret is required");
  }
  if (Buffer.byteLength(config.auth.secret) < 16) {
    throw new Error("ClusterGroup: auth.secret must be at least 16 bytes (32+ recommended)");
  }
  const transport = config.transport;
  if (transport.type !== "socket.io" && transport.type !== "http") {
    throw new Error(`ClusterGroup: unknown transport type: ${String((transport as { type?: string }).type)}`);
  }
  if (transport.listen) {
    const { port } = transport.listen;
    if (!Number.isInteger(port) || port < 0 || port > 65535) {
      throw new Error(`ClusterGroup: invalid listen port: ${String(port)}`);
    }
  }
  const maxMessageBytes = config.policies?.maxMessageBytes;
  if (maxMessageBytes !== undefined && (!Number.isFinite(maxMessageBytes) || maxMessageBytes <= 0)) {
    throw new Error(`ClusterGroup: invalid maxMessageBytes: ${String(maxMessageBytes)}`);
  }
  const rate = config.policies?.rateLimit;
  if (rate && (!Number.isFinite(rate.perSecond) || rate.perSecond <= 0 || !Number.isFinite(rate.burst) || rate.burst <= 0)) {
    throw new Error("ClusterGroup: invalid rateLimit policy");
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

function statusForCode(code: ActorErrorCode): number {
  if (code === "auth_failed" || code === "cluster_mismatch") return 403;
  if (code === "unknown_address" || code === "actor_terminated") return 404;
  if (code === "rate_limited") return 429;
  if (code === "delivery_failed") return 413;
  if (code === "request_timeout") return 504;
  return 500;
}

// ============================================================================
// Socket.IO transport
// ============================================================================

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
  const pendingDials = new Map<string, Promise<ActorSendResult>>();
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
      ack(outcome.ok ? outcome.reply : { error: { code: outcome.code, message: outcome.message } });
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
    if (!node) throw new Error(`ClusterGroup: cluster ${clusterName} has no bound node`);
    const token = createHmac("sha256", secret).update(`${clusterName}:${node}`).digest("hex");
    return { cluster: clusterName, node, token };
  }

  function dial(node: string): Promise<ActorSendResult> {
    const existing = pendingDials.get(node);
    if (existing) return existing;

    const url = peers[node];
    if (!url) {
      return Promise.resolve(actorErr("unknown_node", `no peer configured for node ${node}`));
    }

    const dialPromise = new Promise<ActorSendResult>((resolve) => {
      let settled = false;
      const socket = ioClient(url, {
        path: CLUSTER_PATH,
        transports: ["websocket"],
        reconnection: true,
        auth: handshakeAuth(),
      });

      const finish = (result: ActorSendResult): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        pendingDials.delete(node);
        resolve(result);
      };

      const timer = setTimeout(() => {
        finish(actorErr("transport_failed", `connect timeout: ${node}`));
        socket.close();
      }, DEFAULT_CONNECT_TIMEOUT_MS);

      socket.on("connect", () => {
        connections.set(node, socket);
        finish(actorOk());
      });
      socket.on("connect_error", (error: Error) => {
        const code = error.message.includes("cluster_auth_failed") ? "auth_failed" : "transport_failed";
        finish(actorErr(code, `connect failed: ${node}: ${error.message}`));
        socket.close();
      });
      socket.on("send", (raw: unknown) => onRaw(raw));
      socket.on("request", async (raw: unknown, ack: (response: unknown) => void) => {
        const outcome = await onRequest(raw);
        ack(outcome.ok ? outcome.reply : { error: { code: outcome.code, message: outcome.message } });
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
    | { readonly error: { readonly code: ActorErrorCode; readonly message: string } };

  async function connect(node: string): Promise<Connection> {
    const existing = connections.get(node);
    if (existing && existing.connected) return { socket: existing };

    const dialed = await dial(node);
    if (dialed.isErr) {
      const detail = dialed.raw as { readonly message?: string } | undefined;
      return { error: { code: dialed.error, message: detail?.message ?? dialed.error } };
    }

    const socket = connections.get(node);
    if (!socket || !socket.connected) {
      return { error: { code: "transport_failed", message: `not connected to ${node}` } };
    }
    return { socket };
  }

  async function send(envelope: RemoteEnvelope): Promise<ActorSendResult> {
    const linked = await connect(envelope.to.node);
    if ("error" in linked) return actorErr(linked.error.code, linked.error.message);
    linked.socket.emit("send", envelope);
    return actorOk();
  }

  async function request(envelope: RemoteEnvelope): Promise<Result<unknown, ActorErrorCode>> {
    const node = envelope.to.node;
    const linked = await connect(node);
    if ("error" in linked) return actorFail<unknown>(linked.error.code, linked.error.message);
    const socket = linked.socket;

    const timeoutMs = clampRequestTimeout(envelope.timeoutMs, DEFAULT_REQUEST_TIMEOUT_MS) + 1000;
    return new Promise<Result<unknown, ActorErrorCode>>((resolve) => {
      socket.timeout(timeoutMs).emit("request", envelope, (error: Error | null, response: unknown) => {
        if (error) {
          resolve(actorFail<unknown>("request_timeout", `request timed out: ${node}`));
          return;
        }
        if (response && typeof response === "object" && "error" in response) {
          const failure = (response as { error: { code: ActorErrorCode; message: string } }).error;
          resolve(actorFail<unknown>(failure.code, failure.message));
          return;
        }
        resolve(Ok(response));
      });
    });
  }

  async function close(): Promise<void> {
    for (const socket of connections.values()) socket.disconnect();
    connections.clear();
    pendingDials.clear();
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

// ============================================================================
// HTTP transport
// ============================================================================

function createHttpTransport(params: TransportParams): Transport {
  const { config, maxMessageBytes, onRaw, onRequest } = params;
  const transportConfig = config.transport;
  const peers = transportConfig.peers ?? {};

  let server: ReturnType<typeof Bun.serve> | null = null;

  if (transportConfig.listen) {
    server = Bun.serve({
      port: transportConfig.listen.port,
      hostname: transportConfig.listen.host ?? "127.0.0.1",
      async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname !== SEND_PATH) return new Response("not found", { status: 404 });
        if (request.method !== "POST") return new Response("method not allowed", { status: 405 });

        const declared = Number(request.headers.get("content-length") ?? "0");
        if (Number.isFinite(declared) && declared > maxMessageBytes) {
          return new Response("too large", { status: 413 });
        }

        const body = await request.text();
        if (Buffer.byteLength(body) > maxMessageBytes) {
          return new Response("too large", { status: 413 });
        }

        let raw: unknown;
        try {
          raw = JSON.parse(body);
        } catch {
          return new Response("bad json", { status: 400 });
        }

        const headers = { "content-type": "application/json" };

        if ((raw as { kind?: unknown }).kind === "request") {
          const requestOutcome = await onRequest(raw);
          if (requestOutcome.ok) {
            return new Response(JSON.stringify(requestOutcome.reply), { status: 200, headers });
          }
          return new Response(
            JSON.stringify({ error: { code: requestOutcome.code, message: requestOutcome.message } }),
            { status: statusForCode(requestOutcome.code), headers },
          );
        }

        const outcome = onRaw(raw);
        if (outcome.ok) return new Response(null, { status: 202 });
        return new Response(outcome.message, { status: statusForCode(outcome.code) });
      },
    });
  }

  const boundPort = server?.port;

  async function send(envelope: RemoteEnvelope): Promise<ActorSendResult> {
    const node = envelope.to.node;
    const base = peers[node];
    if (!base) return actorErr("unknown_node", `no peer configured for node ${node}`);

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
        return actorErr("auth_failed", `peer rejected envelope: ${response.status}`);
      }
      if (response.status === 413) {
        return actorErr("delivery_failed", "peer rejected oversized envelope");
      }
      if (response.status === 429) {
        return actorErr("rate_limited", "peer rate-limited the envelope");
      }
      return actorErr("transport_failed", `peer responded ${response.status}`);
    } catch (error) {
      if (controller.signal.aborted) return actorErr("send_timeout", `send timed out: ${node}`);
      const message = error instanceof Error ? error.message : String(error);
      return actorErr("transport_failed", `send failed: ${node}: ${message}`);
    } finally {
      clearTimeout(timer);
    }
  }

  async function request(envelope: RemoteEnvelope): Promise<Result<unknown, ActorErrorCode>> {
    const node = envelope.to.node;
    const base = peers[node];
    if (!base) return actorFail<unknown>("unknown_node", `no peer configured for node ${node}`);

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
        return actorFail<unknown>("request_timeout", `request timed out: ${node}`);
      }
      if (!response.ok) {
        if (response.status === 401 || response.status === 403) {
          return actorFail<unknown>("auth_failed", `peer rejected request: ${response.status}`);
        }
        if (response.status === 429) {
          return actorFail<unknown>("rate_limited", "peer rate-limited the request");
        }
        if (response.status === 413) {
          return actorFail<unknown>("delivery_failed", "peer rejected oversized request");
        }
        return actorFail<unknown>("transport_failed", `peer responded ${response.status}`);
      }
      const raw = await response.json().catch(() => null);
      if (raw === null) return actorFail<unknown>("delivery_failed", "peer returned an invalid reply");
      if (typeof raw === "object" && raw !== null && "error" in raw) {
        const failure = (raw as { error: { code: ActorErrorCode; message: string } }).error;
        return actorFail<unknown>(failure.code, failure.message);
      }
      return Ok(raw);
    } catch (error) {
      if (controller.signal.aborted) return actorFail<unknown>("request_timeout", `request timed out: ${node}`);
      const message = error instanceof Error ? error.message : String(error);
      return actorFail<unknown>("transport_failed", `request failed: ${node}: ${message}`);
    } finally {
      clearTimeout(timer);
    }
  }

  async function close(): Promise<void> {
    if (server) {
      server.stop(true);
      server = null;
    }
  }

  return {
    send,
    request,
    close,
    ready: async () => ({ port: boundPort }),
  };
}

// ============================================================================
// Cluster group
// ============================================================================

/**
 * Declare transport, auth, and policies once; bind the result to a supervisor,
 * a supervision group, or an individual actor. A handle is node-scoped.
 *
 * @example
 * const compute = createClusterGroup({
 *   name: "compute",
 *   transport: { type: "socket.io", listen: { port: 4700 } },
 *   auth: { secret: clusterSecret },
 * });
 * const supervisor = createSupervisor({ node: "node-a", cluster: compute });
 */
export function createClusterGroup(config: ClusterConfig): ClusterRuntime {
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
    if (closed) return { ok: false, code: "transport_failed", message: "cluster is closed" };
    if (!localNode) return { ok: false, code: "unknown_address", message: "cluster has no bound node" };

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
      return { ok: false, code: "rate_limited", message: `rate limit exceeded for ${envelope.from.node}` };
    }

    for (const fn of listeners) fn(envelope);
    return { ok: true };
  }

  /** Validate, deliver, and await `ctx.reply` for an inbound request. */
  async function processRequest(raw: unknown): Promise<RequestOutcome> {
    if (closed) return { ok: false, code: "transport_failed", message: "cluster is closed" };
    if (!localNode) return { ok: false, code: "unknown_address", message: "cluster has no bound node" };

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
      return { ok: false, code: "rate_limited", message: `rate limit exceeded for ${envelope.from.node}` };
    }

    const handler = requestHandlers.values().next().value as InboundRequestHandler | undefined;
    if (!handler) {
      return { ok: false, code: "unknown_address", message: "cluster has no request handler" };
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
        finish({ ok: false, code: "request_timeout", message: `request timed out: ${envelope.id}` });
      }, timeoutMs);

      try {
        cleanup = handler(
          envelope,
          (data) => finish({
            ok: true,
            reply: createReplyEnvelope({ secret, request: envelope, from: envelope.to, data }),
          }),
          (error) => finish({ ok: false, code: error.code, message: error.message }),
        );
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        finish({ ok: false, code: "delivery_failed", message });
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
      transport = config.transport.type === "socket.io"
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
  }): Promise<ActorSendResult> {
    if (closed) return actorErr("transport_failed", "cluster is closed");
    if (!localNode) return actorErr("unknown_address", "cluster has no bound node");

    const { from, to, msg, data } = params;
    if (from.cluster !== clusterName || to.cluster !== clusterName) {
      return actorErr("cluster_mismatch", `both endpoints must belong to cluster ${clusterName}`);
    }

    const remoteFrom: RemoteActorAddress = { cluster: from.cluster, node: from.node, actor: from.actor };
    const remoteTo: RemoteActorAddress = { cluster: to.cluster, node: to.node, actor: to.actor };

    let envelope: RemoteEnvelope;
    try {
      envelope = createRemoteEnvelope({ secret, from: remoteFrom, to: remoteTo, msg, data });
    } catch {
      return actorErr("delivery_failed", "envelope is not JSON-serializable");
    }

    const size = envelopeByteSize(envelope);
    if (size === null) return actorErr("delivery_failed", "envelope is not JSON-serializable");
    if (size > maxMessageBytes) {
      return actorErr("delivery_failed", `envelope exceeds ${maxMessageBytes} bytes`);
    }

    return ensureTransport().send(envelope);
  }

  async function requestDirected(params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
    readonly timeoutMs: number;
  }): Promise<Result<RemoteEnvelope, ActorErrorCode>> {
    if (closed) return actorFail<RemoteEnvelope>("transport_failed", "cluster is closed");
    if (!localNode) return actorFail<RemoteEnvelope>("unknown_address", "cluster has no bound node");

    const { from, to, msg, data, timeoutMs } = params;
    if (from.cluster !== clusterName || to.cluster !== clusterName) {
      return actorFail<RemoteEnvelope>("cluster_mismatch", `both endpoints must belong to cluster ${clusterName}`);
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
      return actorFail<RemoteEnvelope>("delivery_failed", "request is not JSON-serializable");
    }

    const size = envelopeByteSize(envelope);
    if (size === null) return actorFail<RemoteEnvelope>("delivery_failed", "request is not JSON-serializable");
    if (size > maxMessageBytes) {
      return actorFail<RemoteEnvelope>("delivery_failed", `request exceeds ${maxMessageBytes} bytes`);
    }

    const response = await ensureTransport().request(envelope);
    if (response.isErr) {
      const detail = response.raw as { readonly message?: string } | undefined;
      return actorFail<RemoteEnvelope>(response.error, detail?.message ?? response.error);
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
    if (closed) throw new Error(`ClusterGroup ${clusterName} is closed`);
    if (!localNode) localNode = node;
    else if (localNode !== node) {
      throw new Error(`ClusterGroup ${clusterName} is already bound to node ${localNode}`);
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
