# galben-p2p-gossip

Manages gossip-based message propagation between Galben peers using libp2p pubsub.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/gossip`).

## Features

- Chain-specific gossip topics
- Message identification and validation
- Message publication and subscription lifecycle

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
