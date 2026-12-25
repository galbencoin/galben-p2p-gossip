module galben.org/node/internal/p2p/gossip

go 1.27.4

require (
	galben.org/node/internal/block v0.0.0 // indirect
	galben.org/node/internal/identity v0.0.0 // indirect
	galben.org/node/internal/monetary v0.0.0 // indirect
	galben.org/node/internal/poas/asr v0.0.0 // indirect
	galben.org/node/internal/poas/pos v0.0.0 // indirect
	galben.org/node/internal/poas/pow v0.0.0 // indirect
	galben.org/node/internal/protocol v0.0.0 // indirect
	galben.org/node/internal/transaction v0.0.0 // indirect
	github.com/cloudflare/circl v1.6.5 // indirect
	github.com/decred/dcrd/dcrec/secp256k1/v4 v4.4.1 // indirect
	github.com/hashicorp/golang-lru/v2 v2.0.7 // indirect
	github.com/ipfs/go-cid v0.6.2 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/libp2p/go-buffer-pool v0.1.0 // indirect
	github.com/libp2p/go-msgio v0.3.0 // indirect
	github.com/minio/sha256-simd v1.0.1 // indirect
	github.com/mr-tron/base58 v1.3.1 // indirect
	github.com/multiformats/go-base32 v0.1.0 // indirect
	github.com/multiformats/go-base36 v0.2.0 // indirect
	github.com/multiformats/go-multiaddr v0.16.1 // indirect
	github.com/multiformats/go-multiaddr-fmt v0.1.0 // indirect
	github.com/multiformats/go-multibase v0.3.0 // indirect
	github.com/multiformats/go-multicodec v0.10.0 // indirect
	github.com/multiformats/go-multihash v0.3.0 // indirect
	github.com/multiformats/go-multistream v0.6.1 // indirect
	github.com/multiformats/go-varint v0.1.0 // indirect
	github.com/pion/dtls/v3 v3.1.14 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/stun/v3 v3.1.5 // indirect
	github.com/pion/transport/v5 v5.0.0 // indirect
	github.com/spaolacci/murmur3 v1.1.0 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/exp v0.0.0-20261221221335-b60be12c2001 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/telemetry v0.0.0-20261116191925-e77a43154acb // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	lukechampine.com/blake3 v1.5.3 // indirect
)

require (
	galben.org/node/internal/crypto v0.0.0
	galben.org/node/internal/p2p v0.0.0
	github.com/libp2p/go-libp2p v0.55.0
	github.com/libp2p/go-libp2p-pubsub v0.20.0
)

replace (
	galben.org/node/internal/block v0.0.0 => ../galben-block
	galben.org/node/internal/chain v0.0.0 => ../galben-chain
	galben.org/node/internal/config v0.0.0 => ../galben-config
	galben.org/node/internal/crypto v0.0.0 => ../galben-crypto
	galben.org/node/internal/genesis v0.0.0 => ../galben-genesis
	galben.org/node/internal/identity v0.0.0 => ../galben-identity
	galben.org/node/internal/ledger v0.0.0 => ../galben-ledger
	galben.org/node/internal/mempool v0.0.0 => ../galben-mempool
	galben.org/node/internal/mining v0.0.0 => ../galben-mining
	galben.org/node/internal/monetary v0.0.0 => ../galben-monetary
	galben.org/node/internal/p2p v0.0.0 => ../galben-p2p
	galben.org/node/internal/p2p/compact v0.0.0 => ../galben-p2p-compact
	galben.org/node/internal/p2p/discovery v0.0.0 => ../galben-p2p-discovery
	galben.org/node/internal/p2p/peers v0.0.0 => ../galben-p2p-peers
	galben.org/node/internal/p2p/service v0.0.0 => ../galben-p2p-service
	galben.org/node/internal/p2p/sync v0.0.0 => ../galben-p2p-sync
	galben.org/node/internal/p2p/transport v0.0.0 => ../galben-p2p-transport
	galben.org/node/internal/poas/asr v0.0.0 => ../galben-poas-asr
	galben.org/node/internal/poas/pos v0.0.0 => ../galben-poas-pos
	galben.org/node/internal/poas/pow v0.0.0 => ../galben-poas-pow
	galben.org/node/internal/protocol v0.0.0 => ../galben-protocol
	galben.org/node/internal/state v0.0.0 => ../galben-state
	galben.org/node/internal/storage v0.0.0 => ../galben-storage
	galben.org/node/internal/storage/blockfile v0.0.0 => ../galben-storage-blockfile
	galben.org/node/internal/storage/disk v0.0.0 => ../galben-storage-disk
	galben.org/node/internal/storage/memory v0.0.0 => ../galben-storage-memory
	galben.org/node/internal/transaction v0.0.0 => ../galben-transaction
	galben.org/node/internal/validation v0.0.0 => ../galben-validation
)
