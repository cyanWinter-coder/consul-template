// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

// Package vaulttoken owns the lifecycle of the single Vault token that is
// shared by every Vault dependency: initial token unwrapping, renewal with
// backoff, token replacement (e.g. from a Vault Agent token file) and
// termination when the token is revoked or expires.
//
// All renewal is converged into one session goroutine instead of letting
// each template/view renew on its own. Every replacement of the token bumps
// a generation counter; renewal responses that belong to a superseded
// generation ("late responses") are discarded and never update the state of
// the current token.
package vaulttoken

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/vault/api"
)

// ErrorKind classifies user-visible token errors so callers can tell an
// authentication failure apart from a network failure and an expiry.
type ErrorKind int

const (
	// ErrorKindAuth means Vault rejected the token itself (revoked or
	// invalid). Retrying with the same token will not help.
	ErrorKindAuth ErrorKind = iota
	// ErrorKindNetwork means the token could not be renewed because Vault
	// was unreachable or returned a transient error, and the configured
	// retries were exhausted.
	ErrorKindNetwork
	// ErrorKindExpired means the token lease ran out before a renewal
	// could be completed, or the token is not renewable.
	ErrorKindExpired
)

// Error is a user-visible token lifecycle error.
type Error struct {
	Kind ErrorKind
	Err  error
}

func (e *Error) Error() string {
	switch e.Kind {
	case ErrorKindAuth:
		return fmt.Sprintf("vault token authentication failed "+
			"(the token was revoked or is invalid): %s", e.Err)
	case ErrorKindNetwork:
		return fmt.Sprintf("vault token renewal failed after a network "+
			"error and retries were exhausted: %s", e.Err)
	case ErrorKindExpired:
		return fmt.Sprintf("vault token expired and can no longer be used: %s", e.Err)
	default:
		return e.Err.Error()
	}
}

func (e *Error) Unwrap() error { return e.Err }

const (
	// defaultRenewAttempts bounds the backoff loop when no RetryFunc is
	// configured. The lease-expiry check usually terminates the loop first.
	defaultRenewAttempts = 8
	// defaultBackoffBase is the first backoff sleep when no RetryFunc is
	// configured.
	defaultBackoffBase = time.Second
	// defaultBackoffMax caps the backoff sleep when no RetryFunc is
	// configured.
	defaultBackoffMax = 30 * time.Second
)

// Options configures a Session.
type Options struct {
	// Unwrap indicates the raw token is a wrapped token that must be
	// unwrapped against Vault before use.
	Unwrap bool

	// Renew indicates the session should renew the token until it is
	// stopped, the token is revoked, or the lease expires.
	Renew bool

	// RetryFunc decides, given the number of failed attempts, whether to
	// retry a failed renewal and how long to back off. If nil, a default
	// exponential backoff is used.
	RetryFunc func(attempt int) (retry bool, sleep time.Duration)
}

// Session is the single owner of the Vault client's token. It is the only
// component allowed to call SetToken on the shared client, so every read
// performed by any dependency always uses the token of the current
// generation.
type Session struct {
	client *api.Client
	opts   Options

	mu         sync.RWMutex
	token      string
	generation uint64
	fatalErr   error

	errCh   chan error
	resetCh chan struct{}
	stopCh  chan struct{}

	startOnce sync.Once
	stopOnce  sync.Once
}

// NewSession unpacks the raw token, installs it on the client as generation
// 1 and returns the session. Call Start to begin renewal.
func NewSession(client *api.Client, rawToken string, opts Options) (*Session, error) {
	token, err := Unpack(client, rawToken, opts.Unwrap)
	if err != nil {
		return nil, err
	}
	s := &Session{
		client:     client,
		opts:       opts,
		token:      token,
		generation: 1,
		errCh:      make(chan error, 1),
		resetCh:    make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
	}
	client.SetToken(token)
	return s, nil
}

// Unpack grabs the real token from a raw token (secret-wrapped JSON, cubbyhole
// unwrapping, surrounding whitespace).
func Unpack(client *api.Client, token string, unwrap bool) (string, error) {
	// If vault agent specifies wrap_ttl for the token it is returned as
	// a SecretWrapInfo struct marshalled into JSON instead of the normal raw
	// token. This checks for that and pulls out the token if it is the case.
	var wrapinfo api.SecretWrapInfo
	if err := json.Unmarshal([]byte(token), &wrapinfo); err == nil {
		token = wrapinfo.Token
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", fmt.Errorf("empty token")
	}

	if unwrap {
		client.SetToken(token) // needs to be set to unwrap
		secret, err := client.Logical().Unwrap(token)
		switch {
		case err != nil:
			return token, fmt.Errorf("vault unwrap: %s", err)
		case secret == nil:
			return token, fmt.Errorf("vault unwrap: no secret")
		case secret.Auth == nil:
			return token, fmt.Errorf("vault unwrap: no secret auth")
		case secret.Auth.ClientToken == "":
			return token, fmt.Errorf("vault unwrap: no token returned")
		default:
			token = secret.Auth.ClientToken
		}
	}
	return token, nil
}

// Start begins the single renewal goroutine. It is a no-op if renewal is
// disabled or the session was already started.
func (s *Session) Start() {
	s.startOnce.Do(func() {
		if !s.opts.Renew {
			return
		}
		go s.run()
	})
}

// Token returns the token of the current generation.
func (s *Session) Token() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.token
}

// Generation returns the current token generation. It is incremented every
// time the token is replaced.
func (s *Session) Generation() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.generation
}

// Err returns the fatal error that terminated the session, if any. Reads
// should not be attempted with this session's token once Err is non-nil.
func (s *Session) Err() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.fatalErr
}

// ErrCh delivers the first fatal session error (authentication failure,
// exhausted network retries, or expiry). It never delivers transient
// renewal errors that are still backing off.
func (s *Session) ErrCh() <-chan error {
	return s.errCh
}

// UpdateToken replaces the current token with a new one (e.g. read from a
// Vault Agent token file), bumping the generation. Any renewal response
// still in flight for the old token is discarded by the renewal loop. The
// token is swapped atomically: if unpacking fails the old token stays in
// place.
func (s *Session) UpdateToken(rawToken string) error {
	token, err := Unpack(s.client, rawToken, s.opts.Unwrap)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.fatalErr != nil {
		err := s.fatalErr
		s.mu.Unlock()
		return err
	}
	s.token = token
	s.generation++
	generation := s.generation
	s.mu.Unlock()

	s.client.SetToken(token)
	log.Printf("[INFO] (vaulttoken) updated to new token (generation %d)", generation)

	// Wake the renewal loop so it re-learns the lease of the new token.
	select {
	case s.resetCh <- struct{}{}:
	default:
	}
	return nil
}

// Stop terminates the session and its renewal loop.
func (s *Session) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
}

// fatal records the terminal error, notifies ErrCh and stops the session.
func (s *Session) fatal(err error) {
	s.mu.Lock()
	if s.fatalErr == nil {
		s.fatalErr = err
	}
	s.mu.Unlock()

	log.Printf("[ERR] (vaulttoken) %s", err)
	select {
	case s.errCh <- err:
	default:
	}
	s.Stop()
}

// current returns the token and its generation, atomically.
func (s *Session) current() (string, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.token, s.generation
}

// run is the single renewal loop for the session.
func (s *Session) run() {
	var (
		retries   int
		leaseExp  time.Time
		haveLease bool
		wake      time.Time
	)

	for {
		// Learn the lease of the current token generation: first pass, or
		// the token was just replaced.
		if !haveLease {
			_, gen := s.current()
			secret, err := s.client.Auth().Token().LookupSelf()
			if err != nil {
				if s.Generation() != gen {
					// The token was replaced while the lookup was in
					// flight; discard this late response.
					log.Printf("[TRACE] (vaulttoken) discarding lookup "+
						"error for superseded token generation: %s", err)
					continue
				}
				delay, ok := s.backoffOrFatal(err, &retries, leaseExp)
				if !ok {
					return
				}
				wake = time.Now().Add(delay)
			} else {
				if s.Generation() != gen {
					// Late lookup response for a superseded token; the
					// pending reset will re-lookup the current one.
					continue
				}
				ttl, renewable := tokenLease(secret)
				if !renewable {
					s.fatal(&Error{Kind: ErrorKindExpired,
						Err: errors.New("token is not renewable")})
					return
				}
				if ttl <= 0 {
					s.fatal(&Error{Kind: ErrorKindExpired,
						Err: errors.New("token has no remaining TTL")})
					return
				}
				leaseExp = time.Now().Add(ttl)
				haveLease = true
				retries = 0
				wake = time.Now().Add(renewalSleep(ttl))
			}
		}

		// Wait for the next renewal window, a token replacement, or stop.
		select {
		case <-s.stopCh:
			return
		case <-s.resetCh:
			haveLease = false
			retries = 0
			continue
		case <-time.After(time.Until(wake)):
		}

		// Renew the token exactly as captured for this generation, so a
		// token replacement mid-flight cannot renew the wrong token.
		token, gen := s.current()
		secret, err := s.client.Auth().Token().RenewTokenAsSelf(token, 0)
		if err != nil {
			if s.Generation() != gen {
				// Late error for a superseded token; the pending reset
				// will drive renewal of the current one.
				log.Printf("[TRACE] (vaulttoken) discarding renewal "+
					"error for superseded token generation: %s", err)
				continue
			}
			delay, ok := s.backoffOrFatal(err, &retries, leaseExp)
			if !ok {
				return
			}
			wake = time.Now().Add(delay)
			continue
		}
		if s.Generation() != gen {
			// Late renewal response for a superseded token; it must not
			// update the lease state of the new generation.
			log.Printf("[TRACE] (vaulttoken) discarding renewal response " +
				"for superseded token generation")
			continue
		}

		ttl, renewable := tokenLease(secret)
		if !renewable {
			s.fatal(&Error{Kind: ErrorKindExpired,
				Err: errors.New("token is no longer renewable")})
			return
		}
		if ttl <= 0 {
			s.fatal(&Error{Kind: ErrorKindExpired,
				Err: errors.New("token lease expired")})
			return
		}
		leaseExp = time.Now().Add(ttl)
		retries = 0
		wake = time.Now().Add(renewalSleep(ttl))
		log.Printf("[TRACE] (vaulttoken) successfully renewed token (ttl %s)", ttl)
	}
}

// backoffOrFatal handles a failed lookup/renewal for the current generation.
// It returns the backoff delay before the next attempt, or ok=false if the
// session was terminated with a fatal error.
func (s *Session) backoffOrFatal(err error, retries *int, leaseExp time.Time,
) (delay time.Duration, ok bool) {
	if classify(err) == ErrorKindAuth {
		s.fatal(&Error{Kind: ErrorKindAuth, Err: err})
		return 0, false
	}

	// Transient failure: keep backing off, but not past the end of the
	// lease - an unrenewable-by-now token is an expiry, not a network error.
	if !leaseExp.IsZero() && time.Now().After(leaseExp) {
		s.fatal(&Error{Kind: ErrorKindExpired, Err: err})
		return 0, false
	}

	retry, sleep := s.backoff(*retries)
	if !retry {
		s.fatal(&Error{Kind: ErrorKindNetwork, Err: err})
		return 0, false
	}
	*retries++
	log.Printf("[WARN] (vaulttoken) token renewal failed (retry attempt %d "+
		"after %s): %s", *retries, sleep, err)
	return sleep, true
}

// backoff computes the retry sleep for a failed attempt.
func (s *Session) backoff(attempt int) (bool, time.Duration) {
	if s.opts.RetryFunc != nil {
		return s.opts.RetryFunc(attempt)
	}
	if attempt >= defaultRenewAttempts {
		return false, 0
	}
	sleep := defaultBackoffBase << uint(attempt)
	if sleep > defaultBackoffMax {
		sleep = defaultBackoffMax
	}
	// Add jitter so many clients do not retry simultaneously.
	sleep = sleep/2 + time.Duration(rand.Int63n(int64(sleep)/2))
	return true, sleep
}

// classify maps an error from a token endpoint to an error kind.
func classify(err error) ErrorKind {
	var respErr *api.ResponseError
	if errors.As(err, &respErr) {
		switch respErr.StatusCode {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden:
			// Vault rejects the token itself: revoked, invalid, or not
			// permitted. Retrying with the same token will not help.
			return ErrorKindAuth
		default:
			// 5xx, 429, etc: treat as transient.
			return ErrorKindNetwork
		}
	}
	// Connection refused, timeouts, DNS, ... are transient.
	return ErrorKindNetwork
}

// tokenLease extracts the remaining TTL and renewability from a lookup or
// renewal response.
func tokenLease(secret *api.Secret) (time.Duration, bool) {
	renewable, err := secret.TokenIsRenewable()
	if err != nil {
		return 0, false
	}
	ttl, err := secret.TokenTTL()
	if err != nil {
		return 0, renewable
	}
	return ttl, renewable
}

// renewalSleep returns how long to wait before the next renewal: a third of
// the remaining lease with jitter, so a failed renewal can be retried at
// least once before the lease runs out.
func renewalSleep(remaining time.Duration) time.Duration {
	sleep := float64(remaining) / 3.0
	sleep = sleep * (rand.Float64() + 1) / 2.0
	if sleep < float64(time.Second) {
		sleep = float64(time.Second)
	}
	return time.Duration(sleep)
}
