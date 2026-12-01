package slidingwindow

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

// Sweep evicts keys whose newest entry has expired across all shards and returns the evicted count.
func (l *Limiter) Sweep() int {
	nowNs := l.clock.Now().UnixNano()
	total := 0
	for i := range l.shards {
		s := &l.shards[i]
		s.mu.Lock()
		total += l.sweepShardLocked(s, nowNs)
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
