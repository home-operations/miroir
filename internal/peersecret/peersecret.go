/*
Copyright 2026.

Licensed under the GNU Affero General Public License, Version 3 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.gnu.org/licenses/agpl-3.0.html

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package peersecret manages the cluster key that DRBD peer secrets derive
// from. The controller mints the key into a Secret in the release namespace,
// each agent reads it, and every leg of a volume derives the same secret
// from the key and the volume name. A MiroirVolume then holds no secret, so
// read access to it can be granted freely.
package peersecret

import (
	"context"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
	"github.com/home-operations/miroir/internal/nodemap"
)

const (
	// dataKey is the Secret data entry that holds the cluster key.
	dataKey = "key"
	// keySize is the length of a minted key, and the least a read accepts:
	// secrets derived from an empty key would be public knowledge.
	keySize = 32
	// secretSize renders as 48 hex characters. DRBD caps secrets at 64 and
	// silently truncates to 63, so a full SHA-256 in hex does not fit.
	secretSize = 24
	// refreshInterval bounds how long an agent serves its loaded key before
	// it reads the Secret again, and how often the controller looks for a
	// missing one.
	refreshInterval = time.Minute
	// retryInterval is refreshInterval for an agent that holds no key yet.
	// In between it serves the last error, so that a slow API server does
	// not hold up every volume worker in turn.
	retryInterval = 5 * time.Second
	// readTimeout bounds one key read. Reconciles wait on it, and their
	// contexts have no deadline of their own.
	readTimeout = 5 * time.Second
)

// Derive returns the DRBD peer secret of a volume. Every leg must compute
// the same value, so a change to the derivation breaks authentication
// between agents of different releases.
func Derive(key []byte, volume string) (string, error) {
	return expand(key, "miroir drbd peer secret "+volume, secretSize)
}

// KeyID returns a public identifier of the key. Agents publish it, so the
// controller can tell whether they all hold the same key.
func KeyID(key []byte) (string, error) {
	return expand(key, "miroir drbd cluster key id", 8)
}

func expand(key []byte, info string, size int) (string, error) {
	raw, err := hkdf.Key(sha256.New, key, nil, info, size)
	if err != nil {
		return "", fmt.Errorf("peersecret: derive: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

// read loads and checks the cluster key.
func read(ctx context.Context, r client.Reader, name types.NamespacedName) ([]byte, error) {
	secret := &corev1.Secret{}
	if err := r.Get(ctx, name, secret); err != nil {
		return nil, fmt.Errorf("peersecret: read cluster key: %w", err)
	}
	if n := len(secret.Data[dataKey]); n < keySize {
		return nil, fmt.Errorf("peersecret: Secret %s entry %q holds %d bytes, want at least %d", name, dataKey, n, keySize)
	}
	return secret.Data[dataKey], nil
}

// Source hands an agent the cluster key.
type Source struct {
	// Reader must be uncached: a cached read of a Secret the agent may not
	// list would block the calling reconcile until its context ends.
	Reader client.Reader
	// Secret locates the key. An empty name disables derived secrets.
	Secret types.NamespacedName

	mu     sync.Mutex
	key    []byte
	err    error // why key is nil
	readAt time.Time
}

// Key returns the cluster key, reading the Secret again once per
// refreshInterval. A failed refresh keeps the loaded key: the peers still
// use it, and replication must not depend on the API server. On an error the
// caller must not configure DRBD without a secret instead: that turns peer
// authentication off.
func (s *Source) Key(ctx context.Context) ([]byte, error) {
	if s == nil || s.Secret.Name == "" || s.Secret.Namespace == "" {
		return nil, errors.New("peersecret: no cluster key Secret configured")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	interval := refreshInterval
	if s.key == nil {
		interval = retryInterval
	}
	if time.Since(s.readAt) < interval {
		return s.key, s.err
	}
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	key, err := read(readCtx, s.Reader, s.Secret)
	s.readAt = time.Now()
	if err != nil && s.key != nil {
		ctrl.LoggerFrom(ctx).Error(err, "cannot refresh the cluster key; keeping the loaded one")
		return s.key, nil
	}
	s.key, s.err = key, err
	return s.key, s.err
}

// Keeper mints the cluster key when the Secret does not exist, and never
// changes one that does. A lost Secret is safe to mint again: the key only
// authenticates peers, and every agent moves its live connections to the new
// secrets on its next pass.
type Keeper struct {
	Client client.Client
	// Reader must be uncached, for the same reason as Source.Reader.
	Reader client.Reader
	Secret types.NamespacedName
}

// Start mints a missing key now and then once per refreshInterval. A
// failure is logged and retried, never fatal: until the key exists, volumes
// keep their secret in the spec.
func (k *Keeper) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("peersecret")
	t := time.NewTicker(refreshInterval)
	defer t.Stop()
	for {
		if err := k.ensure(ctx); err != nil {
			log.Error(err, "cluster key unavailable", "secret", k.Secret)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (k *Keeper) ensure(ctx context.Context) error {
	if _, err := read(ctx, k.Reader, k.Secret); !apierrors.IsNotFound(err) {
		return err
	}
	key := make([]byte, keySize)
	_, _ = rand.Read(key) // never fails, per its contract
	err := k.Client.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: k.Secret.Namespace, Name: k.Secret.Name},
		Data:       map[string][]byte{dataKey: key},
	})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("peersecret: mint cluster key: %w", err)
	}
	return nil
}

// Ready reports whether the agents of all storage nodes hold the same
// cluster key, and every node in legs is one of them. All storage nodes and
// not only a volume's own: a tie-breaker, client leg or added replica can
// land on any of them later, and could not connect without the key.
func Ready(ctx context.Context, r client.Reader, legs ...string) (bool, error) {
	list := &miroirv1alpha1.MiroirNodeList{}
	if err := r.List(ctx, list); err != nil {
		return false, fmt.Errorf("peersecret: list MiroirNodes: %w", err)
	}
	storage := map[string]bool{}
	ids := map[string]bool{}
	for i := range list.Items {
		n := &list.Items[i]
		// An agent without pools runs client-only: it holds no DRBD legs
		// and publishes no status.
		if len(nodemap.FromSpec(n.Spec).Pools) == 0 {
			continue
		}
		storage[n.Name] = true
		ids[n.Status.DRBDKeyID] = true
	}
	if len(ids) != 1 || ids[""] {
		return false, nil
	}
	return !slices.ContainsFunc(legs, func(node string) bool { return !storage[node] }), nil
}
