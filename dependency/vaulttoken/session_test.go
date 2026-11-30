// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package vaulttoken

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/vault/api"
)

// fakeVault emulates the token endpoints the session uses.
type fakeVault struct {
	mu sync.Mutex

	lookupTTL       int
	lookupRenewable bool
	renewTTL        int

	// renewStatus, when non-zero, is returned for renew-self instead of 200.
	renewStatus int
	// failFirstRenewals makes the first N renewals fail with a 500.
	failFirstRenewals int
	// failToken/failTokenStatus fail renewals carrying a specific token,
	// regardless of renewStatus.
	failToken       string
	failTokenStatus int

	renewCalls  int
	lookupCalls int
	renewTokens []string

	// blockRenew, when non-nil, blocks the renew handler until it is closed.
	blockRenew chan struct{}
}

func newFakeVault() *fakeVault {
	return &fakeVault{
		lookupTTL:       2,
		lookupRenewable: true,
		renewTTL:        2,
	}
}

func (f *fakeVault) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/token/lookup-self", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.lookupCalls++
		ttl, renewable := f.lookupTTL, f.lookupRenewable
		f.mu.Unlock()
		fmt.Fprintf(w, `{"data": {"ttl": %d, "renewable": %t}}`, ttl, renewable)
	})
	mux.HandleFunc("/v1/auth/token/renew-self", func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("X-Vault-Token")
		f.mu.Lock()
		f.renewCalls++
		call := f.renewCalls
		f.renewTokens = append(f.renewTokens, token)
		status := f.renewStatus
		if f.failFirstRenewals > 0 && call <= f.failFirstRenewals {
			status = http.StatusInternalServerError
		}
		if f.failToken != "" && token == f.failToken {
			status = f.failTokenStatus
		}
		ttl := f.renewTTL
		block := f.blockRenew
		f.mu.Unlock()

		if block != nil {
			<-block
		}
		if status != 0 {
			w.WriteHeader(status)
			fmt.Fprint(w, `{"errors": ["boom"]}`)
			return
		}
		fmt.Fprintf(w, `{"auth": {"client_token": %q, "renewable": true, "lease_duration": %d}}`,
			token, ttl)
	})
	return mux
}

func (f *fakeVault) renewCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.renewCalls
}

func (f *fakeVault) lastRenewTokens() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.renewTokens...)
}

func testClient(t *testing.T, h http.Handler) *api.Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	client, err := api.NewClient(&api.Config{Address: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	// Keep the vault client's own retry layer out of the way of the tests.
	client.SetMaxRetries(0)
	return client
}

// fastRetry retries quickly so backoff-heavy tests stay fast.
func fastRetry(attempt int) (bool, time.Duration) {
	return attempt < 100, 5 * time.Millisecond
}

func waitFor(t *testing.T, d time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func tokenErrorKind(t *testing.T, err error) ErrorKind {
	t.Helper()
	var tokErr *Error
	if !errors.As(err, &tokErr) {
		t.Fatalf("expected a *Error, got: %#v", err)
	}
	return tokErr.Kind
}

func TestSession_Renews(t *testing.T) {
	fv := newFakeVault()
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	waitFor(t, 5*time.Second, "at least one renewal", func() bool {
		return fv.renewCount() >= 1
	})
	if err := s.Err(); err != nil {
		t.Fatalf("unexpected session error: %s", err)
	}
	if got := client.Token(); got != "token-a" {
		t.Errorf("client token = %q, want %q", got, "token-a")
	}
	if got := s.Generation(); got != 1 {
		t.Errorf("generation = %d, want 1", got)
	}
}

func TestSession_AuthFailureIsFatal(t *testing.T) {
	fv := newFakeVault()
	fv.renewStatus = http.StatusForbidden
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	select {
	case err := <-s.ErrCh():
		if kind := tokenErrorKind(t, err); kind != ErrorKindAuth {
			t.Fatalf("expected auth error, got kind %d (%s)", kind, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expected a fatal auth error")
	}
	if s.Err() == nil {
		t.Error("Err() should report the fatal error")
	}
}

func TestSession_NetworkFailureBacksOffThenRecovers(t *testing.T) {
	fv := newFakeVault()
	fv.failFirstRenewals = 2
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	waitFor(t, 5*time.Second, "renewal to eventually succeed", func() bool {
		return fv.renewCount() >= 3
	})
	select {
	case err := <-s.ErrCh():
		t.Fatalf("transient network errors must not be fatal: %s", err)
	default:
	}
}

func TestSession_NetworkFailurePastLeaseIsExpiry(t *testing.T) {
	fv := newFakeVault()
	fv.lookupTTL = 1 // 1 second lease
	fv.renewStatus = http.StatusInternalServerError
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	select {
	case err := <-s.ErrCh():
		if kind := tokenErrorKind(t, err); kind != ErrorKindExpired {
			t.Fatalf("expected expiry error, got kind %d (%s)", kind, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expected an expiry error")
	}
}

func TestSession_RetriesExhaustedIsNetworkError(t *testing.T) {
	fv := newFakeVault()
	fv.renewStatus = http.StatusInternalServerError
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{
		Renew: true,
		RetryFunc: func(attempt int) (bool, time.Duration) {
			return attempt < 2, time.Millisecond
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	select {
	case err := <-s.ErrCh():
		if kind := tokenErrorKind(t, err); kind != ErrorKindNetwork {
			t.Fatalf("expected network error, got kind %d (%s)", kind, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expected a network error")
	}
}

func TestSession_NonRenewableTokenIsExpiry(t *testing.T) {
	fv := newFakeVault()
	fv.lookupRenewable = false
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	select {
	case err := <-s.ErrCh():
		if kind := tokenErrorKind(t, err); kind != ErrorKindExpired {
			t.Fatalf("expected expiry error, got kind %d (%s)", kind, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expected an expiry error")
	}
}

func TestSession_UpdateTokenBumpsGeneration(t *testing.T) {
	fv := newFakeVault()
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	if err := s.UpdateToken(" token-b "); err != nil {
		t.Fatal(err)
	}
	if got := s.Generation(); got != 2 {
		t.Errorf("generation = %d, want 2", got)
	}
	if got := client.Token(); got != "token-b" {
		t.Errorf("client token = %q, want %q", got, "token-b")
	}

	// Renewals after the update must use the new token.
	waitFor(t, 5*time.Second, "renewal with the new token", func() bool {
		for _, tok := range fv.lastRenewTokens() {
			if tok == "token-b" {
				return true
			}
		}
		return false
	})
}

func TestSession_UpdateTokenAtomicOnError(t *testing.T) {
	fv := newFakeVault()
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()

	if err := s.UpdateToken("  "); err == nil {
		t.Fatal("expected an error for an empty token")
	}
	if got := client.Token(); got != "token-a" {
		t.Errorf("client token = %q, want the old token %q", got, "token-a")
	}
	if got := s.Generation(); got != 1 {
		t.Errorf("generation = %d, want 1", got)
	}
}

// A renewal response that belongs to a superseded token generation must
// never update the new session: here a 403 for the old token must not kill
// the session that already moved on to a new token.
func TestSession_LateResponseFromOldTokenDiscarded(t *testing.T) {
	fv := newFakeVault()
	fv.lookupTTL = 4
	fv.renewTTL = 30
	fv.blockRenew = make(chan struct{})
	client := testClient(t, fv.handler())

	s, err := NewSession(client, "token-a", Options{Renew: true, RetryFunc: fastRetry})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.Start()

	// Wait for the renewal of token-a to be in flight (blocked in the
	// handler).
	waitFor(t, 5*time.Second, "renewal of token-a in flight", func() bool {
		return fv.renewCount() == 1
	})

	// Replace the token while the renewal is in flight, then release the
	// in-flight request with an auth error for the old token only.
	if err := s.UpdateToken("token-b"); err != nil {
		t.Fatal(err)
	}
	fv.mu.Lock()
	fv.failToken = "token-a"
	fv.failTokenStatus = http.StatusForbidden
	block := fv.blockRenew
	fv.blockRenew = nil
	fv.mu.Unlock()
	close(block)

	// The late 403 for token-a must be discarded; the session must keep
	// renewing token-b.
	waitFor(t, 5*time.Second, "renewal of token-b", func() bool {
		for _, tok := range fv.lastRenewTokens() {
			if tok == "token-b" {
				return true
			}
		}
		return false
	})
	select {
	case err := <-s.ErrCh():
		t.Fatalf("late response from old token must not be fatal: %s", err)
	default:
	}
	if err := s.Err(); err != nil {
		t.Fatalf("session must not be terminated: %s", err)
	}
	if got := s.Generation(); got != 2 {
		t.Errorf("generation = %d, want 2", got)
	}
}

func TestUnpack(t *testing.T) {
	wrapinfo := api.SecretWrapInfo{Token: "btoken"}
	b, _ := json.Marshal(wrapinfo)

	client, err := api.NewClient(&api.Config{Address: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ in, out string }{
		{in: "atoken", out: "atoken"},
		{in: "  atoken  ", out: "atoken"},
		{in: string(b), out: "btoken"},
	} {
		token, err := Unpack(client, tc.in, false)
		if err != nil {
			t.Errorf("Unpack(%q): %s", tc.in, err)
			continue
		}
		if token != tc.out {
			t.Errorf("Unpack(%q) = %q, want %q", tc.in, token, tc.out)
		}
	}

	if _, err := Unpack(client, "", false); err == nil {
		t.Error("expected an error for an empty token")
	}
}
