# Request and Response

**Category:** Guide

Ask one actor for a result and receive a reply message

## Intent

Some work needs an answer. `request` sends a message, waits for one reply, and
returns it. The actor model stays intact: the reply is a message, not a remote
method call.

## Asking

```typescript
const greeting = await supervisor.request(greeter, "greet", { name: "Ada" }, {
  timeoutMs: 2000,
});

if (greeting.isOk) {
  println(greeting.value.data);
}
```

Inside an actor body:

```typescript
const reply = await ctx.request(other, "ping", { n: 1 });
```

`request` accepts an actor handle or address and returns
`Promise<Result<Message, ActorErrorCode>>`. On success, the value is the reply
message:

- `msg` is `"reply"`.
- `data` is the payload the target passed to `ctx.reply`.
- `from` is the target's address.

The caller default timeout is five seconds. The receiver accepts a timeout up
to 60 seconds.

## Replying

```typescript
greet: (m) => ctx.reply(m, { text: `hi ${m.data.name}` }),
```

Request messages carry a correlation id. `ctx.reply(m, data)` uses it, so you
never handle ids. The method returns `true` when the message was a request and
the reply was sent, and `false` when the message was not a request.

Use `isRequestMessage(m)` when you need to narrow a message type before calling
`reply`.

## One reply per request

- The first reply resolves the request. Later replies have no effect.
- Only the target actor can resolve the request. A reply from any other actor is ignored.
- A request with no reply ends with `request_timeout`.

## Remote targets

The same call works across a cluster. The reply returns over the connection used
for the request, so the calling side does not need a second message route. See
[Clusters and Transport](./transport.md).

## Failure modes

| Code | Meaning |
|---|---|
| `request_timeout` | No reply arrived in time |
| `unknown_address` | The target does not exist |
| `actor_terminated` | The target stopped before replying |
| `cluster_mismatch` | Sender and target are in different clusters, or both are local-only |
| `unknown_node` | No peer is configured for the target node |
| `transport_failed` | The network delivery failed |
| `auth_failed` | The peer rejected the connection or signature |

## Constraints

- At most one reply per request.
- No automatic retries and no offline queue. A disconnected peer fails the request.
- Payloads between nodes are JSON. Tier 2 handles stay local.
- Requests do not trigger supervision by themselves.

## Non-goals

- Remote method invocation
- Request batching or streaming
- Exactly-once delivery

## See Also

- [Addressing](./addressing.md)
- [Fan-out and Reduction](./fan-out.md)
- [Clusters and Transport](./transport.md)
