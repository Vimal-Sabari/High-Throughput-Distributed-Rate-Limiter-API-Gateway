package redisstore

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync/atomic"
)

// nonceGen generates unique per-request Redis ZSET member IDs across replicas and goroutines.
// Format: <16-char random hex prefix>-<monotonic uint64 counter>.
type nonceGen struct {
	prefix [16]byte
	seq    atomic.Uint64
}

func newNonceGen() (*nonceGen, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("redisstore: read crypto/rand for nonce prefix: %w", err)
	}
	g := &nonceGen{}
	hex.Encode(g.prefix[:], raw[:])
	return g, nil
}

func (g *nonceGen) next() string {
	var buf [37]byte
	copy(buf[:16], g.prefix[:])
	buf[16] = '-'
	out := strconv.AppendUint(buf[:17], g.seq.Add(1), 10)
	return string(out)
}
