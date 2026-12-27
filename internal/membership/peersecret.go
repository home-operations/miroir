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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
	"github.com/home-operations/miroir/internal/peersecret"
)

// PeerSecretReconciler moves the DRBD peer secret of existing volumes out of
// the spec: it switches them to the secret derived from the cluster key and
// clears the plain-text one. DRBD checks the secret only when a connection
// is made, so live replication continues while the agents apply the change.
type PeerSecretReconciler struct {
	client.Client
}

// Reconcile switches one volume once all agents hold the same cluster key
// and the volume is Ready. A link that drops before both of its ends applied
// the new secret stays down until they have, and only a Ready volume has the
// redundancy to sit that out.
func (r *PeerSecretReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := r.Get(ctx, req.NamespacedName, vol); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !vol.DeletionTimestamp.IsZero() || !secretInSpec(vol) ||
		vol.Status.Phase != miroirv1alpha1.VolumeReady {
		return ctrl.Result{}, nil
	}
	legs := make([]string, 0, len(vol.Spec.Replicas)+len(vol.Spec.Clients))
	for _, rep := range vol.Spec.Replicas {
		legs = append(legs, rep.Node)
	}
	for _, cl := range vol.Spec.Clients {
		legs = append(legs, cl.Node)
	}
	if ready, err := peersecret.Ready(ctx, r, legs...); err != nil || !ready {
		// The MiroirNode watch revisits the volume when an agent reports a key.
		return ctrl.Result{}, err
	}

	base := vol.DeepCopy()
	vol.Spec.DRBD.DerivedSecret = true
	vol.Spec.DRBD.SharedSecret = ""
	// Strict: a CRD older than this controller would drop derivedSecret but
	// still clear sharedSecret, which turns authentication off.
	err := r.Patch(ctx, vol, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}),
		client.FieldValidation(metav1.FieldValidationStrict))
	if apierrors.IsConflict(err) {
		// The event of the newer object re-runs this reconcile.
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	ctrl.LoggerFrom(ctx).Info("moved the DRBD peer secret out of the volume spec", "volume", vol.Name)
	return ctrl.Result{}, nil
}

// secretInSpec reports whether a replicated volume does not derive its peer
// secret yet. That includes a volume from before secrets existed, which
// replicates without authentication.
func secretInSpec(vol *miroirv1alpha1.MiroirVolume) bool {
	return vol.Spec.DRBD != nil && !vol.Spec.DRBD.DerivedSecret
}

// SetupWithManager registers the reconciler. Volume events are not
// generation-filtered: the phase it waits for is status.
func (r *PeerSecretReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&miroirv1alpha1.MiroirVolume{},
			builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
				vol, ok := o.(*miroirv1alpha1.MiroirVolume)
				return ok && secretInSpec(vol)
			}))).
		Watches(&miroirv1alpha1.MiroirNode{}, enqueueAllVolumes(mgr.GetClient()),
			builder.WithPredicates(keyIDChanged)).
		Named("peersecret").
		Complete(r)
}

// keyIDChanged drops the per-minute status heartbeats. A deleted
// MiroirNode counts: it can be the one that held every volume back.
var keyIDChanged = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		before, okBefore := e.ObjectOld.(*miroirv1alpha1.MiroirNode)
		after, okAfter := e.ObjectNew.(*miroirv1alpha1.MiroirNode)
		return okBefore && okAfter && before.Status.DRBDKeyID != after.Status.DRBDKeyID
	},
}
