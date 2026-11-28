/**
 * Capabilities — explicit authority for resources, layered above the existing
 * resource manager. Pure helpers; the supervisor owns holder/lease state.
 * @module capability
 */

import { randomUUID } from "node:crypto";
import type { Capability, CapabilityConstraints } from "./types";

/** Create an immutable capability. `resource: "*"` covers every resource. */
export function createCapability(params: {
  readonly resource: string;
  readonly methods?: readonly string[];
  readonly expiresAt?: number;
  readonly maxUses?: number;
  readonly transferable?: boolean;
  readonly shareable?: boolean;
}): Capability {
  if (typeof params.resource !== "string" || params.resource.length === 0) {
    throw new Error("Capability: resource is required");
  }
  if (params.expiresAt !== undefined && params.expiresAt <= Date.now()) {
    throw new Error("Capability: expiresAt must be in the future");
  }
  if (params.maxUses !== undefined && (!Number.isInteger(params.maxUses) || params.maxUses < 1)) {
    throw new Error("Capability: maxUses must be a positive integer");
  }
  return Object.freeze({
    id: randomUUID(),
    resource: params.resource,
    methods: params.methods ? Object.freeze([...params.methods]) : undefined,
    expiresAt: params.expiresAt,
    maxUses: params.maxUses,
    transferable: params.transferable !== false,
    shareable: params.shareable !== false,
  });
}

/** Does the capability cover this resource/method pair? */
export function capabilityMatches(capability: Capability, resource: string, method: string): boolean {
  if (!capabilityUsable(capability)) return false;
  if (capability.resource !== "*" && capability.resource !== resource) return false;
  if (!capability.methods) return true;
  return capability.methods.includes("*") || capability.methods.includes(method);
}

export function capabilityUsable(capability: Capability, now = Date.now()): boolean {
  return capability.expiresAt === undefined || capability.expiresAt > now;
}

/**
 * Derive a narrower capability. Never widens authority: resource may only move
 * from `"*"` to a concrete name, methods/expiry/uses can only shrink, and
 * transferable/shareable can only be disabled.
 */
export function extendCapability(source: Capability, constraints: CapabilityConstraints): Capability {
  let resource = source.resource;
  if (constraints.resource !== undefined) {
    if (source.resource !== "*" && source.resource !== constraints.resource) {
      throw new Error("Capability extend: derived resource exceeds the source");
    }
    resource = constraints.resource;
  }

  let methods = source.methods;
  if (constraints.methods) {
    const allowed = source.methods;
    if (allowed && !allowed.includes("*")) {
      const extra = constraints.methods.filter((method) => !allowed.includes(method));
      if (extra.length > 0) {
        throw new Error(`Capability extend: method not permitted by source: ${extra.join(", ")}`);
      }
    }
    methods = Object.freeze([...constraints.methods]);
  }

  const expiresAt = source.expiresAt === undefined
    ? constraints.expiresAt
    : constraints.expiresAt === undefined
      ? source.expiresAt
      : Math.min(source.expiresAt, constraints.expiresAt);

  const maxUses = source.maxUses === undefined
    ? constraints.maxUses
    : constraints.maxUses === undefined
      ? source.maxUses
      : Math.min(source.maxUses, constraints.maxUses);

  return Object.freeze({
    id: randomUUID(),
    resource,
    methods,
    expiresAt,
    maxUses,
    transferable: source.transferable && constraints.transferable !== false,
    shareable: source.shareable && constraints.shareable !== false,
  });
}
