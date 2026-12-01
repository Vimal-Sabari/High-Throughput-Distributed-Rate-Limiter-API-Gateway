package tokenbucket

import "time"

func (l *Limiter) startJanitor() {
	go func() {
		defer close(l.doneCh)
		ticker := time.NewTicker(l.janitorInterval)
		defer ticker.Stop()

		for {
			select {
			case <-l.stopCh:
				return
			case <-ticker.C:
				l.Sweep()
			}
		}
	}()
}

// Sweep evicts idle-full buckets across all shards and returns the number of removed keys.
// Exposed so tests can verify lossless eviction deterministically without waiting on timers.
func (l *Limiter) Sweep() int {
	now := l.clock.Now()
	total := 0
	for i := range l.shards {
		s := &l.shards[i]
		s.mu.Lock()
		total += l.sweepShardLocked(s, now, false)
		s.mu.Unlock()
	}
	return total
}

// Close stops the background janitor goroutine and waits for it to exit.
// Calling Close multiple times is safe and idempotent. Allow remains usable after Close.
func (l *Limiter) Close() {
	l.closeOnce.Do(func() {
		close(l.stopCh)
	})
	<-l.doneCh
}
