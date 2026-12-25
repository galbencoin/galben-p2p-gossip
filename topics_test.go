package gossip

import (
	"galben.org/node/internal/crypto"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"testing"
)

func TestMessageID(t *testing.T) {
	topic := "/galben/example"
	m := &pb.Message{Topic: &topic, Data: []byte{1, 2}}
	want := crypto.SHA3Sum384(append([]byte(topic), 1, 2))
	if ID(m) != string(want[:]) {
		t.Fatal("topic binding")
	}
}
