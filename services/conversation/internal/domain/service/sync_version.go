package service

import (
	"sync"

	"github.com/hxf/im-ddd/pkg/ddd"
)

// SyncVersionGenerator produces strictly monotonically increasing uint64 sync versions
// based on UTC microsecond timestamps with an atomic floor against clock skew or burst writes.
type SyncVersionGenerator struct {
	mu    sync.Mutex
	clock ddd.Clock
	last  uint64
}

// NewSyncVersionGenerator constructs a SyncVersionGenerator backed by clock.
func NewSyncVersionGenerator(clock ddd.Clock) *SyncVersionGenerator {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	return &SyncVersionGenerator{clock: clock}
}

// Next returns the next strictly greater sync version.
func (g *SyncVersionGenerator) Next() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	nowMicro := uint64(g.clock.Now().UTC().UnixMicro())
	if nowMicro <= g.last {
		g.last++
		return g.last
	}
	g.last = nowMicro
	return g.last
}
