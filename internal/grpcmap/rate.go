package grpcmap

import (
	"context"
	"sync"
	"time"
)

// rpcPacer grants starts at regular intervals without accumulating credit.
type rpcPacer struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
}

func rpcInterval(perSecond int) time.Duration {
	if perSecond == 0 {
		return 0
	}
	return 1 + (time.Second-1)/time.Duration(perSecond)
}

func (p *rpcPacer) wait(ctx context.Context) error {
	for {
		p.mu.Lock()
		now := time.Now()
		if !now.Before(p.next) {
			err := ctx.Err()
			if err == nil {
				p.next = now.Add(p.interval)
			}
			p.mu.Unlock()
			return err
		}
		next := p.next
		p.mu.Unlock()
		if err := waitUntil(ctx, next); err != nil {
			return err
		}
	}
}

func waitUntil(ctx context.Context, next time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := time.Until(next)
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
