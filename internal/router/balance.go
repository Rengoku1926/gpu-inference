package router

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// Policy chooses among replicas that have room for one more request.
type Policy string

const (
	// LeastOutstanding picks the replica with the fewest requests in flight.
	// LLM requests vary a hundredfold in length and nobody knows a request's
	// length before it ends, so how busy a replica is right now is the best
	// signal there is.
	LeastOutstanding Policy = "least_outstanding"
	// RoundRobin takes turns, blind to how busy each replica is. Kept to
	// measure against.
	RoundRobin Policy = "round_robin"
)

// Why a request was shed.
const (
	ShedQueueFull     = "queue_full"
	ShedPredictedWait = "predicted_wait"
	ShedQueueTimeout  = "queue_timeout"
)

const (
	// How often the request at the head of a queue looks for new replicas or
	// for a breaker ready to be tried again. Freed slots wake it at once.
	queuePoll = 250 * time.Millisecond
	holdAlpha = 0.2 // weight of the newest request in the average hold time
)

// ShedError means the request was turned away because the model is
// overloaded. Nothing was sent to a replica, so retrying later is safe.
type ShedError struct {
	Model      string
	Reason     string
	RetryAfter time.Duration
}

func (e *ShedError) Error() string {
	return fmt.Sprintf("model %q is overloaded (%s), retry in %s", e.Model, e.Reason, e.RetryAfter)
}

func (e *ShedError) Unwrap() error { return errs.ErrOverloaded }

// errAllTried means every usable replica already failed this request once.
var errAllTried = errors.New("every replica tried")

// outcome of one request on one replica, for its circuit breaker.
type outcome int

const (
	neutral outcome = iota // says nothing about the replica: the client left, or we gave up
	success
	failure
)

// gate is one model's admission state in this router: requests in flight
// on each replica, the queue waiting for a slot, and each replica's breaker.
type gate struct {
	mu       sync.Mutex
	inflight map[int64]int
	breakers map[int64]*breaker
	waiters  []*waiter
	hold     time.Duration // average time a request holds a slot
	slots    int           // free or not, on usable replicas, at the last look
	ready    int           // ready replicas at the last look
}

type waiter struct {
	wake  chan struct{}
	since time.Time
}

func newGate() *gate {
	return &gate{inflight: map[int64]int{}, breakers: map[int64]*breaker{}}
}

func (r *Router) gateFor(modelID int64) *gate {
	g, _ := r.gates.LoadOrStore(modelID, newGate())
	return g.(*gate)
}

// busy reports whether requests are waiting or running.
func (g *gate) busy() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiters) > 0 || len(g.inflight) > 0
}

// slot is a place on one replica, held until release.
type slot struct {
	rep      *model.Replica
	gate     *gate
	start    time.Time
	router   *Router
	once     sync.Once
	answered bool // a probe that was answered; its success is already counted
}

// answer is called when the replica accepts the request. For a probe that
// is enough to close the breaker: waiting for a minute-long stream to end
// would keep everyone else off a healthy replica. Other requests count when
// they end, so a replica that accepts requests and then cuts every stream
// still opens its breaker.
func (s *slot) answer() {
	g := s.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.breakers[s.rep.ID].open() {
		return
	}
	s.answered = true
	s.router.recordBreaker(g, s.rep.ID, success)
	g.wakeHead()
}

func (s *slot) release(o outcome) {
	s.once.Do(func() { s.router.release(s, o) })
}

// acquireAvoiding waits until a usable replica has room, then takes a slot
// on it. Requests wait in arrival order. avoid holds replicas that already
// failed this request; errAllTried is returned once every usable one has.
func (r *Router) acquireAvoiding(ctx context.Context, m *model.Model, avoid map[int64]bool) (*slot, error) {
	g := r.gateFor(m.ID)
	limit := max(m.MaxConcurrency, 1)
	var w *waiter
	leave := func() { // with g.mu held
		if w == nil {
			return
		}
		if i := slices.Index(g.waiters, w); i >= 0 {
			g.waiters = slices.Delete(g.waiters, i, i+1)
			if i == 0 {
				g.wakeHead()
			}
		}
		r.cfg.Metrics.QueueDepth(m.Name, len(g.waiters))
	}

	for {
		g.mu.Lock()
		head := len(g.waiters) == 0 || g.waiters[0] == w
		g.mu.Unlock()

		if head {
			ready, err := r.ready(ctx, m.ID)
			if err != nil {
				g.mu.Lock()
				leave()
				g.mu.Unlock()
				return nil, err
			}
			g.mu.Lock()
			rep, allTried := g.pick(ready, limit, avoid, time.Now(), r.cfg.Policy, r.next.Add(1))
			if rep != nil {
				g.inflight[rep.ID]++
				leave()
				g.wakeHead() // there may be room for the next one too
				g.mu.Unlock()
				if w != nil {
					r.cfg.Metrics.QueueWait(m.Name, time.Since(w.since))
				}
				return &slot{rep: rep, gate: g, start: time.Now(), router: r}, nil
			}
			if allTried {
				leave()
				g.mu.Unlock()
				return nil, errAllTried
			}
			g.mu.Unlock()
		}

		if w == nil {
			g.mu.Lock()
			if reason := r.shouldShed(g, len(g.waiters)+1); reason != "" {
				g.mu.Unlock()
				return nil, r.shed(m.Name, reason)
			}
			w = &waiter{wake: make(chan struct{}, 1), since: time.Now()}
			g.waiters = append(g.waiters, w)
			r.cfg.Metrics.QueueDepth(m.Name, len(g.waiters))
			g.mu.Unlock()
		}

		timer := time.NewTimer(queuePoll)
		select {
		case <-w.wake:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			g.mu.Lock()
			leave()
			g.mu.Unlock()
			return nil, ctx.Err()
		}
		timer.Stop()

		// Waiting for a cold start is bounded by the caller's start timeout
		// instead: there is nothing to shed to while no replica is up.
		g.mu.Lock()
		if g.ready > 0 && time.Since(w.since) > r.cfg.QueueTimeout {
			leave()
			g.mu.Unlock()
			return nil, r.shed(m.Name, ShedQueueTimeout)
		}
		g.mu.Unlock()
	}
}

// shouldShed decides at arrival, which is the cheapest time to say no: the
// request has used nothing yet. position counts this request. g.mu is held.
func (r *Router) shouldShed(g *gate, position int) string {
	if position > r.cfg.MaxQueue {
		return ShedQueueFull
	}
	// Little's law: slots free up at slots/hold per second, so the request
	// at this position waits about position*hold/slots. If that is past the
	// queue timeout it would be shed anyway, after holding a connection.
	if position > 1 && g.ready > 0 && g.slots > 0 && g.hold > 0 {
		if wait := time.Duration(position) * g.hold / time.Duration(g.slots); wait > r.cfg.QueueTimeout {
			return ShedPredictedWait
		}
	}
	return ""
}

func (r *Router) shed(modelName, reason string) error {
	r.cfg.Metrics.Shed(modelName, reason)
	return &ShedError{Model: modelName, Reason: reason, RetryAfter: time.Second}
}

func (r *Router) release(s *slot, o outcome) {
	g := s.gate
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.inflight[s.rep.ID]--; g.inflight[s.rep.ID] <= 0 {
		delete(g.inflight, s.rep.ID)
	}
	if o == success {
		held := time.Since(s.start)
		if g.hold == 0 {
			g.hold = held
		} else {
			g.hold += time.Duration(holdAlpha * float64(held-g.hold))
		}
	}

	if !(o == success && s.answered) { // already counted when the probe was answered
		r.recordBreaker(g, s.rep.ID, o)
	}
	g.wakeHead()
}

// recordBreaker passes an outcome to a replica's breaker. g.mu is held.
func (r *Router) recordBreaker(g *gate, id int64, o outcome) {
	b := g.breakers[id]
	if b == nil && o == failure {
		b = &breaker{}
		g.breakers[id] = b
	}
	if b == nil {
		return
	}
	switch b.record(o, time.Now(), r.cfg.BreakerFailures, r.cfg.BreakerCooldown) {
	case breakerOpened:
		r.cfg.Metrics.Breaker("open")
		r.logger.Warn().Int64("replica_id", id).Int("failures", b.failures).
			Dur("cooldown", b.cooldown).Msg("circuit opened, replica skipped until it cools down")
	case breakerClosed:
		r.cfg.Metrics.Breaker("closed")
		r.logger.Info().Int64("replica_id", id).Msg("circuit closed, replica back in use")
	}
}

// pick returns a replica with room, or nil. allTried is true when every
// replica that may take requests is in avoid. g.mu is held.
func (g *gate) pick(ready []*model.Replica, limit int, avoid map[int64]bool, now time.Time, policy Policy, turn uint64) (best *model.Replica, allTried bool) {
	usable, untried := 0, 0
	bestLoad := limit
	for i := range ready {
		// Start at a different replica each time: round robin's turns, and
		// least outstanding's tie break.
		rep := ready[(turn+uint64(i))%uint64(len(ready))]
		if !g.breakers[rep.ID].allows(now) {
			continue
		}
		usable++
		if avoid[rep.ID] {
			continue
		}
		untried++
		load := g.inflight[rep.ID]
		if load >= limit {
			continue
		}
		if policy == RoundRobin {
			if best == nil {
				best = rep
			}
			continue
		}
		if load < bestLoad {
			best, bestLoad = rep, load
		}
	}
	g.ready, g.slots = len(ready), usable*limit
	g.forget(ready)

	if best != nil {
		g.breakers[best.ID].startProbe(now)
	}
	return best, usable > 0 && untried == 0
}

// forget drops breakers of replicas that are gone, so the maps don't grow.
func (g *gate) forget(ready []*model.Replica) {
	for id := range g.breakers {
		if g.inflight[id] == 0 && !slices.ContainsFunc(ready, func(r *model.Replica) bool { return r.ID == id }) {
			delete(g.breakers, id)
		}
	}
}

// wakeHead lets the first waiter look again. g.mu is held.
func (g *gate) wakeHead() {
	if len(g.waiters) > 0 {
		select {
		case g.waiters[0].wake <- struct{}{}:
		default:
		}
	}
}

// breaker stops sending to a replica that keeps failing. After failures in a
// row it opens: the replica gets nothing for cooldown. Then one request is
// let through as a probe; success closes it, failure opens it again for
// twice as long, up to maxCooldown. A nil breaker is closed.
type breaker struct {
	failures  int
	cooldown  time.Duration
	openUntil time.Time
	probing   bool
}

const maxCooldown = time.Minute

type transition int

const (
	breakerSame transition = iota
	breakerOpened
	breakerClosed
)

func (b *breaker) open() bool { return b != nil && !b.openUntil.IsZero() }

func (b *breaker) allows(now time.Time) bool {
	if !b.open() {
		return true
	}
	return !b.probing && !now.Before(b.openUntil)
}

func (b *breaker) startProbe(now time.Time) {
	if b.open() && !now.Before(b.openUntil) {
		b.probing = true
	}
}

func (b *breaker) record(o outcome, now time.Time, threshold int, cooldown time.Duration) transition {
	wasOpen, wasProbe := b.open(), b.probing
	b.probing = false
	// While open, only the probe's outcome counts: requests sent before the
	// breaker opened are still finishing and would close or extend it.
	if wasOpen && !wasProbe {
		return breakerSame
	}
	switch o {
	case success:
		b.failures, b.cooldown, b.openUntil = 0, 0, time.Time{}
		if wasOpen {
			return breakerClosed
		}
	case failure:
		b.failures++
		switch {
		case wasOpen: // the probe failed
			b.cooldown = min(2*b.cooldown, maxCooldown)
			b.openUntil = now.Add(b.cooldown)
		case b.failures >= threshold:
			b.cooldown = cooldown
			b.openUntil = now.Add(b.cooldown)
			return breakerOpened
		}
	}
	return breakerSame
}
