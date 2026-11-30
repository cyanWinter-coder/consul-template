// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package watch

import (
	"fmt"
	"log"
	"strings"
	"sync"

	"github.com/hashicorp/consul-template/config"
	dep "github.com/hashicorp/consul-template/dependency"
	"github.com/hashicorp/consul-template/dependency/vaulttoken"
)

// VaultTokenManager supervises the single Vault token session shared by all
// dependencies. It owns the token renewal loop (via the session) and, when
// configured, the Vault Agent token file watcher. A fatal session error
// (token revoked or expired) terminates all related watches.
type VaultTokenManager struct {
	// session is the single token session; it is the only writer of the
	// Vault client's token.
	session *vaulttoken.Session

	// watcher polls the Vault Agent token file, if one is configured.
	watcher *Watcher

	// errCh delivers fatal session errors and token file watcher errors.
	errCh chan error

	// doneCh is closed when the manager is stopped.
	doneCh chan struct{}

	stopOnce sync.Once
}

// VaultTokenWatcher sets up the shared Vault token session and, if
// configured, the Vault Agent token file watcher. It returns nil when no
// token is configured.
func VaultTokenWatcher(
	clients *dep.ClientSet, c *config.VaultConfig, doneCh chan struct{},
) (*VaultTokenManager, error) {
	// c.Vault.Token is populated by the config code from all places
	// vault tokens are supported. So if there is no token set here,
	// tokens are not being used.
	rawToken := strings.TrimSpace(config.StringVal(c.Token))
	if rawToken == "" {
		return nil, nil
	}

	retryFunc := RetryFunc(c.Retry.RetryFunc())
	session, err := vaulttoken.NewSession(clients.Vault(), rawToken, vaulttoken.Options{
		Unwrap:    config.BoolVal(c.UnwrapToken),
		Renew:     config.BoolVal(c.RenewToken),
		RetryFunc: retryFunc,
	})
	if err != nil {
		return nil, fmt.Errorf("vaultwatcher: %w", err)
	}
	// All Vault reads share this session's current token generation.
	clients.SetVaultTokenSession(session)
	session.Start()

	m := &VaultTokenManager{
		session: session,
		errCh:   make(chan error, 1),
		doneCh:  make(chan struct{}),
	}

	// Vault Agent Token File process //
	tokenFile := strings.TrimSpace(config.StringVal(c.VaultAgentTokenFile))
	if tokenFile != "" {
		w := NewWatcher(&NewWatcherInput{
			Clients:        clients,
			RetryFuncVault: retryFunc,
		})
		watchLoop, err := watchTokenFile(w, session, tokenFile, rawToken, m.doneCh)
		if err != nil {
			w.Stop()
			session.Stop()
			return nil, fmt.Errorf("vaultwatcher: %w", err)
		}
		m.watcher = w
		go watchLoop()
	}

	go m.forward()

	// Stop the manager when the caller is done.
	if doneCh != nil {
		go func() {
			select {
			case <-doneCh:
				m.Stop()
			case <-m.doneCh:
			}
		}()
	}

	return m, nil
}

// Session returns the token session owned by this manager.
func (m *VaultTokenManager) Session() *vaulttoken.Session {
	if m == nil {
		return nil
	}
	return m.session
}

// ErrCh returns a read-only channel of fatal token errors and token file
// watcher errors.
func (m *VaultTokenManager) ErrCh() <-chan error {
	if m == nil {
		return nil
	}
	return m.errCh
}

// Stop halts the token session and the token file watcher.
func (m *VaultTokenManager) Stop() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		close(m.doneCh)
		m.session.Stop()
		m.watcher.Stop()
	})
}

// forward relays session and watcher errors onto errCh. A fatal session
// error (token revoked or expired) terminates all related watches.
func (m *VaultTokenManager) forward() {
	var watcherErrCh <-chan error
	if m.watcher != nil {
		watcherErrCh = m.watcher.ErrCh()
	}
	for {
		select {
		case err := <-m.session.ErrCh():
			log.Printf("[ERR] (vaultwatcher) token session terminated: %s", err)
			select {
			case m.errCh <- err:
			case <-m.doneCh:
			}
			// The token is gone for good; stop the related watches.
			m.Stop()
			return
		case err := <-watcherErrCh:
			select {
			case m.errCh <- err:
			case <-m.doneCh:
				return
			}
		case <-m.doneCh:
			return
		}
	}
}

// watchTokenFile returns a loop that feeds tokens from a Vault Agent token
// file into the session. The loop runs until stopCh is closed.
func watchTokenFile(
	w *Watcher, session *vaulttoken.Session, tokenFile, rawToken string,
	stopCh <-chan struct{},
) (func(), error) {
	atf, err := dep.NewVaultAgentTokenQuery(tokenFile)
	if err != nil {
		return nil, fmt.Errorf("vaultwatcher: %w", err)
	}
	if _, err := w.Add(atf); err != nil {
		w.Stop()
		return nil, fmt.Errorf("vaultwatcher: %w", err)
	}
	return func() {
		for {
			select {
			case v := <-w.DataCh():
				newRawToken := strings.TrimSpace(v.Data().(string))
				if newRawToken == rawToken {
					break
				}
				// The session swaps the token atomically and bumps the
				// token generation; on error the old token stays in place.
				if err := session.UpdateToken(newRawToken); err != nil {
					log.Printf("[INFO] (vaultwatcher) %s", err)
					break
				}
				rawToken = newRawToken
			case <-stopCh:
				return
			}
		}
	}, nil
}
