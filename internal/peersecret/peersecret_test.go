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

package peersecret

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
)

const (
	nodeA = "node-a"
	nodeB = "node-b"
)

var (
	keyName = types.NamespacedName{Namespace: "miroir-system", Name: "miroir-drbd-key"}
	errAPI  = errors.New("connection refused")
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, miroirv1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func keySecret(key []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: keyName.Namespace, Name: keyName.Name},
		Data:       map[string][]byte{dataKey: key},
	}
}

func TestDerive(t *testing.T) {
	key := bytes.Repeat([]byte{1}, keySize)
	got, err := Derive(key, "pvc-1")
	if err != nil {
		t.Fatal(err)
	}
	// Pinned: agents of two releases must agree on the value.
	if want := "584c41701359851a59c6dac83453c225e4162a35d0c5fd45"; got != want {
		t.Fatalf("Derive = %s, want %s", got, want)
	}
	otherVolume, err := Derive(key, "pvc-2")
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := Derive(bytes.Repeat([]byte{2}, keySize), "pvc-1")
	if err != nil {
		t.Fatal(err)
	}
	if got == otherVolume || got == otherKey {
		t.Fatal("the secret must depend on both the key and the volume")
	}
}

func TestKeyID(t *testing.T) {
	first, err := KeyID(bytes.Repeat([]byte{1}, keySize))
	if err != nil {
		t.Fatal(err)
	}
	second, err := KeyID(bytes.Repeat([]byte{2}, keySize))
	if err != nil {
		t.Fatal(err)
	}
	// Pinned: the controller compares the IDs of agents of two releases.
	if want := "82ef82a2ed63a4f1"; first != want {
		t.Fatalf("KeyID = %s, want %s", first, want)
	}
	if first == second {
		t.Fatal("two keys must not share an ID")
	}
}

func TestSourceKey(t *testing.T) {
	key := bytes.Repeat([]byte{1}, keySize)
	tests := []struct {
		name    string
		source  *Source
		wantErr bool
	}{
		{name: "nil source", source: nil, wantErr: true},
		{name: "no Secret name", source: &Source{Secret: types.NamespacedName{Namespace: "ns"}}, wantErr: true},
		{name: "no namespace", source: &Source{Secret: types.NamespacedName{Name: "key"}}, wantErr: true},
		{name: "missing Secret", source: &Source{
			Reader: fake.NewClientBuilder().WithScheme(newScheme(t)).Build(), Secret: keyName,
		}, wantErr: true},
		{name: "empty key", source: &Source{
			Reader: fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keySecret(nil)).Build(), Secret: keyName,
		}, wantErr: true},
		{name: "short key", source: &Source{
			Reader: fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keySecret(key[1:])).Build(), Secret: keyName,
		}, wantErr: true},
		{name: "valid key", source: &Source{
			Reader: fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keySecret(key)).Build(), Secret: keyName,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.source.Key(t.Context())
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && !bytes.Equal(got, key) {
				t.Fatalf("key = %x, want %x", got, key)
			}
		})
	}
}

// A replaced key must reach the agent, and an API outage must not take the
// loaded key away from it.
func TestSourceKeyRefresh(t *testing.T) {
	first, second := bytes.Repeat([]byte{1}, keySize), bytes.Repeat([]byte{2}, keySize)
	var getErr error
	reads := 0
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keySecret(first)).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
			key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			reads++
			if getErr != nil {
				return getErr
			}
			return c.Get(ctx, key, obj, opts...)
		}}).Build()
	s := &Source{Reader: c, Secret: keyName}
	want := func(key []byte, wantReads int) {
		t.Helper()
		got, err := s.Key(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, key) || reads != wantReads {
			t.Fatalf("key = %x after %d reads, want %x after %d", got, reads, key, wantReads)
		}
	}
	expire := func() { s.readAt = time.Now().Add(-refreshInterval) }

	want(first, 1)
	if err := c.Update(t.Context(), keySecret(second)); err != nil {
		t.Fatal(err)
	}
	want(first, 1) // still fresh

	getErr = errAPI
	expire()
	want(first, 2)
	want(first, 2) // a failed refresh waits out the interval too

	getErr = nil
	expire()
	want(second, 3)
}

// Every volume worker of an agent asks for the key, so without one they must
// share the last error instead of each waiting out a read.
func TestSourceKeyRetry(t *testing.T) {
	key := bytes.Repeat([]byte{1}, keySize)
	getErr := errAPI
	reads := 0
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keySecret(key)).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
			key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			reads++
			if getErr != nil {
				return getErr
			}
			return c.Get(ctx, key, obj, opts...)
		}}).Build()
	s := &Source{Reader: c, Secret: keyName}
	for range 3 {
		if _, err := s.Key(t.Context()); !errors.Is(err, errAPI) {
			t.Fatalf("err = %v, want %v", err, errAPI)
		}
	}
	if reads != 1 {
		t.Fatalf("%d reads within the retry interval, want 1", reads)
	}

	getErr = nil
	s.readAt = time.Now().Add(-retryInterval)
	got, err := s.Key(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, key) || reads != 2 {
		t.Fatalf("key = %x after %d reads, want %x after 2", got, reads, key)
	}
}

func TestKeeperEnsure(t *testing.T) {
	get := func(t *testing.T, c client.Client) []byte {
		t.Helper()
		s := &corev1.Secret{}
		if err := c.Get(t.Context(), keyName, s); err != nil {
			t.Fatal(err)
		}
		return s.Data[dataKey]
	}
	ensure := func(c client.Client) error {
		return (&Keeper{Client: c, Reader: c, Secret: keyName}).ensure(t.Context())
	}

	t.Run("mints a missing key once", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
		if err := ensure(c); err != nil {
			t.Fatal(err)
		}
		minted := get(t, c)
		if len(minted) != keySize || bytes.Equal(minted, make([]byte, keySize)) {
			t.Fatalf("minted key = %x, want %d random bytes", minted, keySize)
		}
		if err := ensure(c); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(get(t, c), minted) {
			t.Fatal("an existing key must not change")
		}
	})
	t.Run("reports an unusable key and leaves it alone", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keySecret([]byte("short"))).Build()
		if err := ensure(c); err == nil {
			t.Fatal("want an error for a short key")
		}
		if got := string(get(t, c)); got != "short" {
			t.Fatalf("key = %q, want it untouched", got)
		}
	})
	t.Run("does not mint when the read fails", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return errAPI
			},
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
				t.Error("must not create")
				return nil
			},
		}).Build()
		if err := ensure(c); !errors.Is(err, errAPI) {
			t.Fatalf("err = %v, want %v", err, errAPI)
		}
	})
}

func TestReady(t *testing.T) {
	node := func(name, keyID string) *miroirv1alpha1.MiroirNode {
		return &miroirv1alpha1.MiroirNode{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: miroirv1alpha1.MiroirNodeSpec{Pools: []miroirv1alpha1.MiroirNodePool{
				{Name: "default", LVMThin: &miroirv1alpha1.LVMThinPool{}},
			}},
			Status: miroirv1alpha1.MiroirNodeStatus{DRBDKeyID: keyID},
		}
	}
	clientOnly := &miroirv1alpha1.MiroirNode{ObjectMeta: metav1.ObjectMeta{Name: "client-only"}}
	tests := []struct {
		name  string
		nodes []client.Object
		legs  []string
		want  bool
	}{
		{name: "no storage nodes"},
		{name: "one key", nodes: []client.Object{node(nodeA, "id-1"), node(nodeB, "id-1")}, legs: []string{nodeA}, want: true},
		{name: "two keys", nodes: []client.Object{node(nodeA, "id-1"), node(nodeB, "id-2")}, legs: []string{nodeA}},
		{name: "one node without a key", nodes: []client.Object{node(nodeA, "id-1"), node(nodeB, "")}, legs: []string{nodeA}},
		{name: "no node with a key", nodes: []client.Object{node(nodeA, ""), node(nodeB, "")}, legs: []string{nodeA}},
		{name: "node without pools", nodes: []client.Object{node(nodeA, "id-1"), clientOnly}, want: true},
		{name: "leg outside the topology", nodes: []client.Object{node(nodeA, "id-1")}, legs: []string{nodeA, nodeB}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(tt.nodes...).Build()
			got, err := Ready(t.Context(), c, tt.legs...)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("Ready = %v, want %v", got, tt.want)
			}
		})
	}
}
