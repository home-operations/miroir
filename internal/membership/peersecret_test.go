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

package membership

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
)

const (
	plainSecret = "0123456789abcdef"
	keyID       = "id-1"
)

// keyNode is a storage node whose agent reports the given cluster key.
func keyNode(name, id string) *miroirv1alpha1.MiroirNode {
	return &miroirv1alpha1.MiroirNode{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: miroirv1alpha1.MiroirNodeSpec{Pools: []miroirv1alpha1.MiroirNodePool{
			{Name: poolDefault, LVMThin: &miroirv1alpha1.LVMThinPool{}},
		}},
		Status: miroirv1alpha1.MiroirNodeStatus{DRBDKeyID: id},
	}
}

func TestPeerSecretReconcile(t *testing.T) {
	ready := []client.Object{keyNode(nodeA, keyID), keyNode(nodeB, keyID)}
	tests := []struct {
		name  string
		nodes []client.Object
		edit  func(*miroirv1alpha1.MiroirVolume)
		want  miroirv1alpha1.DRBDSpec
	}{
		{
			name: "moves the secret out of the spec", nodes: ready,
			want: miroirv1alpha1.DRBDSpec{Port: 7000, DerivedSecret: true},
		},
		{
			name: "adds authentication to a volume without a secret", nodes: ready,
			edit: func(v *miroirv1alpha1.MiroirVolume) { v.Spec.DRBD.SharedSecret = "" },
			want: miroirv1alpha1.DRBDSpec{Port: 7000, DerivedSecret: true},
		},
		{
			name:  "waits for every agent",
			nodes: []client.Object{keyNode(nodeA, keyID), keyNode(nodeB, keyID), keyNode(nodeC, "")},
			want:  miroirv1alpha1.DRBDSpec{Port: 7000, SharedSecret: plainSecret},
		},
		{
			name:  "waits while the agents hold different keys",
			nodes: []client.Object{keyNode(nodeA, keyID), keyNode(nodeB, "id-2")},
			want:  miroirv1alpha1.DRBDSpec{Port: 7000, SharedSecret: plainSecret},
		},
		{
			name: "waits for the agent of a client leg", nodes: ready,
			edit: func(v *miroirv1alpha1.MiroirVolume) {
				v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: nodeC}}
			},
			want: miroirv1alpha1.DRBDSpec{Port: 7000, SharedSecret: plainSecret},
		},
		{
			name: "waits for a degraded volume", nodes: ready,
			edit: func(v *miroirv1alpha1.MiroirVolume) { v.Status.Phase = miroirv1alpha1.VolumeDegraded },
			want: miroirv1alpha1.DRBDSpec{Port: 7000, SharedSecret: plainSecret},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := freezeVol()
			v.Spec.DRBD.SharedSecret = plainSecret
			v.Status.Phase = miroirv1alpha1.VolumeReady
			if tt.edit != nil {
				tt.edit(v)
			}
			c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(append(tt.nodes, v)...).
				WithInterceptorFuncs(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch,
					obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					po := (&client.PatchOptions{}).ApplyOptions(opts)
					if po.FieldValidation != metav1.FieldValidationStrict {
						t.Errorf("fieldValidation = %q; an outdated CRD would drop derivedSecret", po.FieldValidation)
					}
					return c.Patch(ctx, obj, patch, opts...)
				}}).Build()
			r := &PeerSecretReconciler{Client: c}
			name := types.NamespacedName{Name: v.Name}
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: name}); err != nil {
				t.Fatal(err)
			}
			got := &miroirv1alpha1.MiroirVolume{}
			if err := c.Get(t.Context(), name, got); err != nil {
				t.Fatal(err)
			}
			if *got.Spec.DRBD != tt.want {
				t.Fatalf("drbd = %+v, want %+v", *got.Spec.DRBD, tt.want)
			}
		})
	}
}

// Every agent publishes its MiroirNode status once a minute; only a change
// of the key report may enqueue every volume.
func TestKeyIDChanged(t *testing.T) {
	without, with := keyNode(nodeA, ""), keyNode(nodeA, keyID)
	if keyIDChanged.Update(event.UpdateEvent{ObjectOld: with, ObjectNew: with}) {
		t.Fatal("a heartbeat must not pass")
	}
	if !keyIDChanged.Update(event.UpdateEvent{ObjectOld: without, ObjectNew: with}) {
		t.Fatal("a new key must pass")
	}
	if !keyIDChanged.Delete(event.DeleteEvent{Object: without}) {
		t.Fatal("a removed node must pass")
	}
}
