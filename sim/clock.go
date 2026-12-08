package sim

import "time"

var defaultEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// SimClock provides a deterministic virtual clock controlled exclusively by the simulator.
type SimClock struct {
	now time.Time
}

// NewSimClock creates a SimClock initialized at a fixed epoch.
func NewSimClock() *SimClock {
	return &SimClock{now: defaultEpoch}
}

// Now returns the current virtual time.
func (c *SimClock) Now() time.Time {
	return c.now
}

// Advance moves the virtual clock forward by d. It panics if d is negative.
func (c *SimClock) Advance(d time.Duration) {
	if d < 0 {
		panic("sim: negative clock advance")
	}
	c.now = c.now.Add(d)
}

// AdvanceTo moves the virtual clock forward to t. It panics if t is before Now().
func (c *SimClock) AdvanceTo(t time.Time) {
	if t.Before(c.now) {
		panic("sim: cannot advance clock backwards")
	}
	c.now = t
}
