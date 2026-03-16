package snowflake

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	epoch       int64 = 1704067200000
	nodeBits    uint8 = 10
	sequenceBit uint8 = 12
	maxNodeID         = int64(1<<nodeBits - 1)
	maxSeq            = int64(1<<sequenceBit - 1)
)

type Generator struct {
	mu        sync.Mutex
	nodeID    int64
	lastStamp int64
	seq       int64
}

func New(nodeID int64) (*Generator, error) {
	if nodeID < 0 || nodeID > maxNodeID {
		return nil, errors.New("snowflake node id out of range")
	}
	return &Generator{nodeID: nodeID}, nil
}

func (g *Generator) NextString() string {
	return fmt.Sprintf("%d", g.NextID())
}

func (g *Generator) NextID() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now().UnixMilli()
	if now < g.lastStamp {
		now = g.lastStamp
	}
	if now == g.lastStamp {
		g.seq = (g.seq + 1) & maxSeq
		if g.seq == 0 {
			for now <= g.lastStamp {
				now = time.Now().UnixMilli()
			}
		}
	} else {
		g.seq = 0
	}
	g.lastStamp = now

	tsPart := (now - epoch) << (nodeBits + sequenceBit)
	nodePart := g.nodeID << sequenceBit
	return tsPart | nodePart | g.seq
}
