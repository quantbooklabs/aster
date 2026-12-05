package main

import (
	"context"
	"sync"
	"time"
)

// venueStatusRepublishInterval is how often the current venue-WS status is
// re-published even without a transition, so a browser tab that (re)connects
// mid-outage converges on the true state quickly instead of waiting
// indefinitely for the next connect/disconnect edge.
const venueStatusRepublishInterval = 10 * time.Second

// asterVenueStatus aggregates the health of aster's two independent
// venue-side sockets — the shared market-data WS (asterWS) and each
// account's user-data WS (userDataConn, one per account since a listenKey is
// account-scoped) — into a single changes.service.aster.venue_status signal.
// Reported "connected" only while every tracked socket is currently up, so
// the UI's single per-venue dot reflects the worst of the two.
type asterVenueStatus struct {
	cfg  *Config
	send chan<- *Envelope

	mu       sync.Mutex
	marketUp bool
	userUp   map[string]bool // account ID -> up
	status   string
	since    int64
}

// newAsterVenueStatus pre-registers every configured account as "down" in
// userUp. Without this, an account with no entry yet (its user-data socket
// hasn't connected for the first time) is vacuously treated as "up" by
// recomputeLocked's range loop, letting the combined status flash "connected"
// as soon as the market socket alone comes up.
func newAsterVenueStatus(cfg *Config, accounts []AccountConfig, send chan<- *Envelope) *asterVenueStatus {
	userUp := make(map[string]bool, len(accounts))
	for _, acct := range accounts {
		userUp[acct.AccountID] = false
	}
	return &asterVenueStatus{cfg: cfg, send: send, userUp: userUp}
}

// setMarket and setUser are safe to call on a nil *asterVenueStatus (e.g. in
// tests that construct asterWS/userDataConn without one) — they become no-ops.

func (s *asterVenueStatus) setMarket(ctx context.Context, up bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.marketUp = up
	s.recomputeLocked(ctx)
}

func (s *asterVenueStatus) setUser(ctx context.Context, accountID string, up bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.userUp[accountID] = up
	s.recomputeLocked(ctx)
}

// recomputeLocked must be called with s.mu held; it unlocks before returning.
func (s *asterVenueStatus) recomputeLocked(ctx context.Context) {
	allUp := s.marketUp
	for _, up := range s.userUp {
		allUp = allUp && up
	}
	status := VenueStatusReconnecting
	if allUp {
		status = VenueStatusConnected
	}
	changed := status != s.status
	if changed {
		s.status = status
		s.since = time.Now().UnixNano()
	}
	since := s.since
	s.mu.Unlock()
	if changed {
		s.publish(ctx, status, since)
	}
}

// republish re-sends the current status unconditionally — used by the
// periodic safety-net tick so a client that missed the last transition
// converges without waiting for the next one.
func (s *asterVenueStatus) republish(ctx context.Context) {
	s.mu.Lock()
	status, since := s.status, s.since
	s.mu.Unlock()
	if status == "" {
		return
	}
	s.publish(ctx, status, since)
}

func (s *asterVenueStatus) publish(ctx context.Context, status string, since int64) {
	if s.send == nil {
		return
	}
	env := NewVenueStatusEvent(s.cfg.Name, s.cfg.Venue, status, since)
	sendOrderEnv(ctx, s.send, env)
}

// run publishes the initial status and then periodically re-announces the
// current combined status. Blocks until ctx is cancelled.
//
// setMarket/setUser are wired into the market and per-account user-data WS
// goroutines, which main.go starts well before this one (they're launched
// inline in the account setup loop; this is started last, after route
// seeding/reconciliation). If a socket already connected and reported in by
// the time this runs, s.status is no longer "" — in that case we must not
// clobber it back to "reconnecting", or a fast-connecting venue never gets a
// correcting publish and the UI stays stuck on the stale initial state.
func (s *asterVenueStatus) run(ctx context.Context) {
	s.mu.Lock()
	if s.status == "" {
		s.status = VenueStatusReconnecting
		s.since = time.Now().UnixNano()
	}
	status, since := s.status, s.since
	s.mu.Unlock()
	s.publish(ctx, status, since)

	ticker := time.NewTicker(venueStatusRepublishInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.republish(ctx)
		case <-ctx.Done():
			return
		}
	}
}
