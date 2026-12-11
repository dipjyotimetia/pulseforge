package controller

import (
	"sync"
	"time"
)

// clockWindow is how many recent heartbeat round trips the estimate draws
// from. The shortest one wins: its queueing delay is smallest, so the
// midpoint assumption is least wrong. A sliding window keeps the estimate
// following slow drift.
const clockWindow = 16

type clockSample struct {
	offset time.Duration
	rtt    time.Duration
}

// clockEstimator turns heartbeat round trips into an estimate of the
// controller's wall clock minus the worker's, NTP style: with t0 the
// worker's send time, t1 the controller's receive time and t3 the worker's
// receive time, offset = t1 - (t0+t3)/2 and the error is at most rtt/2.
type clockEstimator struct {
	mu      sync.Mutex
	samples []clockSample
	next    int
}

func (c *clockEstimator) observe(sentUnixNano, controllerUnixNano, recvUnixNano int64) {
	if sentUnixNano <= 0 || controllerUnixNano <= 0 || recvUnixNano < sentUnixNano {
		return
	}
	rtt := recvUnixNano - sentUnixNano
	// Halve each side before adding so two Unix-nano values cannot overflow.
	mid := sentUnixNano/2 + recvUnixNano/2 + (sentUnixNano%2+recvUnixNano%2)/2
	s := clockSample{offset: time.Duration(controllerUnixNano - mid), rtt: time.Duration(rtt)}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.samples) < clockWindow {
		c.samples = append(c.samples, s)
		return
	}
	c.samples[c.next] = s
	c.next = (c.next + 1) % clockWindow
}

// best returns the offset from the recent sample with the shortest round
// trip, and that round trip. ok is false before any sample.
func (c *clockEstimator) best() (offset, rtt time.Duration, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, s := range c.samples {
		if i == 0 || s.rtt < rtt {
			offset, rtt = s.offset, s.rtt
		}
	}
	return offset, rtt, len(c.samples) > 0
}

// offset is best's offset, or zero before any sample.
func (c *clockEstimator) offset() time.Duration {
	off, _, _ := c.best()
	return off
}

// skewBound is the smallest clock disagreement a measurement proves:
// |offset| less the rtt/2 uncertainty, floored at zero.
func skewBound(offset, rtt time.Duration) time.Duration {
	if offset < 0 {
		offset = -offset
	}
	b := offset - rtt/2
	if b < 0 {
		return 0
	}
	return b
}
