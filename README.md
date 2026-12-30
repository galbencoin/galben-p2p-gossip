# galben-p2p-gossip

Manages gossip-based message propagation between Galben peers using libp2p pubsub.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/gossip`).

## Features

- Chain-specific gossip topics
- Message identification and validation
- Message publication and subscription lifecycle
- Sanitized dependency diagnostics

## Lifecycle

Pass a live libp2p host, a cancellable context, the chain ID and non-nil
`allowed` and `validate` callbacks to `Open` or `OpenWithLogger`. The caller
owns the host and context. Callbacks can run concurrently. Keep them safe for
concurrent use and honor cancellation during validation.

Cancel the context before calling `Topics.Wait`, including when opening fails
after only one topic has started. Wait for the returned consumers even on
error. `Wait` does not close the host or wait for application validators.
The service tracks its own in-flight work separately.

The optional `report` callback receives the message kind and a subscription
error. Each consumer retries independently with exponential backoff from
one second to one minute. A nil error signals the first delivery after
recovery. Resubscribing alone does not clear the error.

With a non-nil logger, `OpenWithLogger` preserves the severity of enabled
dependency events and emits a fixed diagnostic with `component=gossip`.
It discards dependency messages, groups and attributes. A nil logger leaves
the dependency's default logging in place.

## Validation and delivery

The transaction and compact block topics include the chain ID. The message
ID is the 48-byte SHA3-384 digest of the topic bytes followed by the raw
payload. Both topics use `StrictNoSign`. Application signatures remain part
of the payload.

Both local and remote messages must pass `p2p.CheckSize`, which applies the
size range of each message type (at most 512 KiB, for compact blocks). The
router allows another 64 KiB for its own fields. For remote messages, the
immediate peer must be allowed and the application validator must approve
forwarding. A false result maps to `ValidationIgnore`. Validate local content
before calling `Publish`, since local messages bypass the application
validator.
Subscription consumers drain deliveries and monitor subscription health.
They do not apply messages to the ledger.

`Publish` requests at least one peer from the router's readiness check.
It waits up to five seconds for readiness, subject to the caller's earlier
deadline or cancellation. A successful return does not confirm delivery
or acceptance by another node.

Each topic validates up to 32 remote messages at the same time. A single peer
can use all the transaction validators but only two block validators, because
validating a block can wait for that peer to supply missing data. Other
messages wait in arrival order for up to 12 minutes, including validation.
Each topic holds at most 1,024 messages and 32 MiB of payload, and each peer
up to a quarter of both. The router also queues up to 256 messages per peer
before sending and 256 in total before validation. Messages above these limits
are dropped.

The seen-message cache has a ten-minute TTL. GossipSub marks remote
messages as seen before calling the application validator. After a temporary
failure or a drop at the topic limits, an identical remote copy can be
suppressed even when sent by another peer. A local publication of a
previously ignored, undelivered message can still succeed. Use service
synchronization for recovery instead of relying on a duplicate gossip
announcement.

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The libp2p and `go-libp2p-pubsub` modules pinned in `go.mod`.

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

The router tests run GossipSub over an in-memory libp2p network. They use
synthetic payloads to check routing, size limits and callback decisions.
Independent subscriptions observe delivery without ledger synchronization.
Run `go test -race -shuffle=on ./...` to check concurrent execution.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
