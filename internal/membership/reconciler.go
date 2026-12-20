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

// Package membership reconciles replica-set edits on live volumes. An
// operator adds a replica by appending {node} (plus a pool when not the
// default) to spec.replicas (kubectl edit); this reconciler completes the
// entry — backend, DRBD node id, replication address, teardown finalizer,
// FullSync marker — after which
// the node's agent realizes it and DRBD full-syncs the new leg. Removal
// needs no spec-side work: the removed node's agent notices its held
// finalizer and tears down once the remaining replicas are safe.
package membership

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
	"github.com/home-operations/miroir/internal/constants"
	"github.com/home-operations/miroir/internal/nodemap"
)

// Reconciler completes operator-added replica entries on replicated
// volumes. It runs in the controller pod: completion needs the node map
// and Node objects, which agents do not have cluster-wide.
type Reconciler struct {
	client.Client
	// Nodes yields the storage topology — the same map CreateVolume
	// places from — folded from the MiroirNode CRs per reconcile.
	Nodes nodemap.Source
	// PVs reads PersistentVolumes uncached (the manager's APIReader):
	// the PVC-ref backfill needs one PV per unlabeled volume, once, not
	// a cluster-wide PV informer.
	PVs client.Reader
}

// Reconcile fills in NodeID/Address/FullSync for incomplete replica
// entries and ensures every placed node holds its teardown finalizer.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	vol := &miroirv1alpha1.MiroirVolume{}
	if err := r.Get(ctx, req.NamespacedName, vol); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !vol.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if err := r.ensurePVCRef(ctx, vol); err != nil {
		return ctrl.Result{}, err
	}
	if vol.Spec.DRBD == nil {
		// Unreplicated volumes cannot change membership: DRBD internal
		// metadata cannot be slipped under a live filesystem (the CRD
		// validation rule already blocks such edits).
		return ctrl.Result{}, nil
	}
	nodes, err := r.Nodes.Map(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	changed := false
	for i := range vol.Spec.Replicas {
		rep := &vol.Spec.Replicas[i]
		if rep.Address != "" {
			continue
		}
		if err := r.complete(ctx, nodes, vol, rep); err != nil {
			if errors.Is(err, errBadPlacement) {
				// Unknown node or duplicate: only a volume spec edit or a
				// topology change could fix it, and both re-trigger this
				// controller (the MiroirNode watch), so skip it without a
				// requeue; the volume's other entries still complete.
				log.Error(err, "cannot complete added replica",
					"volume", vol.Name, "node", rep.Node)
				continue
			}
			// Transient (Node not registered yet, InternalIP not posted):
			// requeue with backoff — nothing else wakes this controller.
			return ctrl.Result{}, err
		}
		changed = true
	}
	for i := range vol.Spec.Clients {
		cl := &vol.Spec.Clients[i]
		if cl.Address != "" {
			continue
		}
		if err := r.completeClient(ctx, nodes, vol, cl); err != nil {
			if errors.Is(err, errBadPlacement) {
				log.Error(err, "cannot complete client leg",
					"volume", vol.Name, "node", cl.Node)
				continue
			}
			return ctrl.Result{}, err
		}
		changed = true
	}
	// Only completed entries: a skipped one may name a node no agent will
	// ever release the finalizer from.
	for _, rep := range vol.Spec.Replicas {
		if rep.Address != "" && controllerutil.AddFinalizer(vol, constants.FinalizerPrefix+rep.Node) {
			changed = true
		}
	}
	for _, cl := range vol.Spec.Clients {
		if cl.Address != "" && controllerutil.AddFinalizer(vol, constants.FinalizerPrefix+cl.Node) {
			changed = true
		}
	}
	// The record goes out first and ends the pass: a completed leg can
	// leave at once, and an id not recorded by then is lost with it. The
	// patch's own event brings the pass that completes (SetupWithManager),
	// where nextNodeID hands out the ids just recorded.
	if recorded, err := r.recordNodeIDs(ctx, vol); err != nil || recorded {
		return ctrl.Result{}, err
	}
	if changed {
		if err := r.Update(ctx, vol); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("completed replica membership", "volume", vol.Name)
	}
	return ctrl.Result{}, nil
}

// recordNodeIDs brings status.nodeIDs in step with vol's completed legs,
// those completed in memory included, so nextNodeID can hand a leg that
// left and returns the id it held. Derived from the spec on every pass, so
// a leg completed before the field existed is caught up. recorded reports
// a patch sent.
func (r *Reconciler) recordNodeIDs(ctx context.Context, vol *miroirv1alpha1.MiroirVolume) (recorded bool, err error) {
	record := nodeIDRecord(vol)
	if maps.Equal(record, vol.Status.NodeIDs) {
		return false, nil
	}
	base := vol.DeepCopy()
	vol.Status.NodeIDs = record
	return true, r.Status().Patch(ctx, vol, client.MergeFrom(base))
}

// nodeIDRecord is status.nodeIDs with every completed leg's id noted. A
// node whose recorded id another node now holds loses its entry: the id
// is no longer its to return to.
func nodeIDRecord(vol *miroirv1alpha1.MiroirVolume) map[string]int32 {
	record := maps.Clone(vol.Status.NodeIDs)
	note := func(node string, id int32) {
		maps.DeleteFunc(record, func(other string, held int32) bool { return held == id && other != node })
		if record == nil {
			record = map[string]int32{}
		}
		record[node] = id
	}
	for _, rep := range vol.Spec.Replicas {
		if rep.Address != "" {
			note(rep.Node, rep.NodeID)
		}
	}
	for _, cl := range vol.Spec.Clients {
		if cl.Address != "" {
			note(cl.Node, cl.NodeID)
		}
	}
	return record
}

// errBadPlacement marks a completion failure that only a spec edit can fix
// (unknown node, duplicate), as opposed to a transient one (Node not
// registered yet) that must be retried.
var errBadPlacement = errors.New("replica placement is invalid")

// ensurePVCRef stamps the PVC-ref labels on volumes created before the
// provisioner passed PVC metadata: the bound PV shares the volume's name
// and carries the claim in its claimRef. New volumes are labeled by
// CreateVolume itself, so this reads at most one PV per legacy volume. A
// missing PV, a foreign one, or an empty claimRef leaves the volume
// unlabeled — nothing to requeue on, metrics fall back to the CR name.
func (r *Reconciler) ensurePVCRef(ctx context.Context, vol *miroirv1alpha1.MiroirVolume) error {
	if vol.Labels[constants.LabelPVCName] != "" {
		return nil
	}
	pv := &corev1.PersistentVolume{}
	if err := r.PVs.Get(ctx, types.NamespacedName{Name: vol.Name}, pv); err != nil {
		return client.IgnoreNotFound(err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != constants.DriverName ||
		pv.Spec.CSI.VolumeHandle != vol.Name || pv.Spec.ClaimRef == nil {
		return nil
	}
	labels := constants.PVCRefLabels(pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.Namespace)
	if labels == nil {
		return nil
	}
	patch := client.MergeFrom(vol.DeepCopy())
	if vol.Labels == nil {
		vol.Labels = map[string]string{}
	}
	maps.Copy(vol.Labels, labels)
	return r.Patch(ctx, vol, patch)
}

// complete fills one added entry in place. NodeID comes from nextNodeID —
// freed ids may be reused; the joiner's just-created metadata forces a
// full sync either way, so a stale bitmap slot on the peers cannot leak as
// data.
func (r *Reconciler) complete(ctx context.Context, nodes nodemap.Map, vol *miroirv1alpha1.MiroirVolume, rep *miroirv1alpha1.Replica) error {
	if _, ok := nodes[rep.Node]; !ok {
		return fmt.Errorf("%w: node %s is not in the storage topology", errBadPlacement, rep.Node)
	}
	// A volume's diskful legs all live in one pool: snapshots and restores
	// are pool-local, so a cross-pool leg would make every snapshot of the
	// volume unrestorable (the CRD's uniformity rule also rejects it once
	// completed — refuse here with the reason instead of conflicting
	// forever). An entry naming no pool inherits the volume's.
	targetPool := volumePool(vol)
	if !rep.Diskless {
		if rep.Pool != "" && nodemap.PoolOrDefault(rep.Pool) != targetPool {
			return fmt.Errorf("%w: the volume's replicas live in pool %q; a replica in pool %q would make its snapshots unrestorable (restores are pool-local)",
				errBadPlacement, targetPool, nodemap.PoolOrDefault(rep.Pool))
		}
		if _, ok := nodes.Pool(rep.Node, targetPool); !ok {
			return fmt.Errorf("%w: node %s has no storage pool %q",
				errBadPlacement, rep.Node, targetPool)
		}
	}
	if err := refuseDuplicate(rep.Node, "spec.replicas", nodesOf(vol.Spec.Replicas)); err != nil {
		return err
	}
	addr, err := resolveAddress(ctx, r.Client, nodes, rep.Node)
	if err != nil {
		return err
	}
	id := nextNodeID(vol, rep.Node)

	if rep.Diskless {
		// Quorum-only entry: a backend or pool is meaningless, and the
		// node map (not the operator's edit) decides backends — clear any
		// typo.
		rep.Backend = ""
		rep.Pool = ""
	} else {
		pool, _ := nodes.Pool(rep.Node, targetPool)
		rep.Backend = pool.Backend
		rep.Pool = targetPool
		rep.FullSync = true
	}
	rep.NodeID = id
	rep.Address = addr
	return nil
}

// completeClient fills one client leg in place. Unlike a replica it needs
// no node-map entry — any node running an agent can consume remotely, and
// its address resolves like a replica's (map override, else InternalIP).
func (r *Reconciler) completeClient(ctx context.Context, nodes nodemap.Map, vol *miroirv1alpha1.MiroirVolume, cl *miroirv1alpha1.VolumeClient) error {
	clients := make([]string, 0, len(vol.Spec.Clients))
	for _, other := range vol.Spec.Clients {
		clients = append(clients, other.Node)
	}
	if err := refuseDuplicate(cl.Node, "spec.clients", clients); err != nil {
		return err
	}
	addr, err := resolveAddress(ctx, r.Client, nodes, cl.Node)
	if err != nil {
		return err
	}
	cl.NodeID = nextNodeID(vol, cl.Node)
	cl.Address = addr
	return nil
}

// nodesOf lists the node names of a replica set.
func nodesOf(reps []miroirv1alpha1.Replica) []string {
	nodes := make([]string, 0, len(reps))
	for _, rep := range reps {
		nodes = append(nodes, rep.Node)
	}
	return nodes
}

// refuseDuplicate rejects a node appearing more than once in a leg list —
// permanent (errBadPlacement): only a spec edit can fix it.
func refuseDuplicate(node, field string, nodes []string) error {
	dup := 0
	for _, n := range nodes {
		if n == node {
			dup++
		}
	}
	if dup > 1 {
		return fmt.Errorf("%w: node %s appears %d times in %s", errBadPlacement, node, dup, field)
	}
	return nil
}

// resolveAddress resolves a leg's replication endpoint, mapping an address
// conflict to errBadPlacement: it is a topology misconfiguration, not a
// transient — like unknown-node, only a topology fix can clear it, and
// that fix re-triggers this controller via the MiroirNode watch.
func resolveAddress(ctx context.Context, c client.Client, nodes nodemap.Map, node string) (string, error) {
	addr, err := nodes.ReplicationAddress(ctx, c, node)
	if err != nil {
		if errors.Is(err, nodemap.ErrAddressConflict) {
			return "", fmt.Errorf("%w: %w", errBadPlacement, err)
		}
		return "", err
	}
	return addr, nil
}

// nextNodeID returns the DRBD node id for self's entry: the id the node
// last held on this volume (status.nodeIDs) while no other completed leg
// uses it, else the lowest id unused by any completed replica or client
// leg other than self. A leg back on its node soon after leaving (a
// consumer rescheduled there) can still be known under its old id, to
// peers that have not dropped it yet or to its own kernel when the
// removal and the return reach the agent as one change. Under a new id
// the peers' adjust fails at new-peer with "name already exists", which
// skips attach, and a node id cannot change on an up resource. Freed ids
// may otherwise be reused; a joiner's just-created metadata forces a
// full sync either way.
func nextNodeID(vol *miroirv1alpha1.MiroirVolume, self string) int32 {
	used := func(id int32) bool {
		return slices.ContainsFunc(vol.Spec.Replicas, func(other miroirv1alpha1.Replica) bool {
			return other.Node != self && other.Address != "" && other.NodeID == id
		}) || slices.ContainsFunc(vol.Spec.Clients, func(other miroirv1alpha1.VolumeClient) bool {
			return other.Node != self && other.Address != "" && other.NodeID == id
		})
	}
	if id, held := vol.Status.NodeIDs[self]; held && !used(id) {
		return id
	}
	id := int32(0)
	for used(id) {
		id++
	}
	return id
}

// SetupWithManager registers the reconciler. Generation-filtered: status
// patches from agents arrive every poll interval and carry nothing this
// reconciler reads. Its own status.nodeIDs patch passes, to bring the pass
// that completes the legs it recorded. The MiroirNode watch revisits every
// volume on a topology edit — a node joining the topology is what
// completes a replica that previously failed with "not in the storage
// topology".
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	nodeIDsRecorded := predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldVol, ok1 := e.ObjectOld.(*miroirv1alpha1.MiroirVolume)
			newVol, ok2 := e.ObjectNew.(*miroirv1alpha1.MiroirVolume)
			return ok1 && ok2 && !maps.Equal(oldVol.Status.NodeIDs, newVol.Status.NodeIDs)
		},
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&miroirv1alpha1.MiroirVolume{},
			builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, nodeIDsRecorded))).
		Watches(&miroirv1alpha1.MiroirNode{}, enqueueAllVolumes(mgr.GetClient()),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Named("membership").
		Complete(r)
}

// enqueueAllVolumes maps a MiroirNode event to every MiroirVolume: which
// volumes a topology change unblocks cannot be known without reconciling
// them, and both objects are cluster-scoped with small counts. Deep-copy
// is off — three reconcilers each list here per node event and only the
// names are read; the items must not be mutated or escape this func.
func enqueueAllVolumes(c client.Client) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []ctrl.Request {
		list := &miroirv1alpha1.MiroirVolumeList{}
		if err := c.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "cannot list volumes for a MiroirNode event")
			return nil
		}
		reqs := make([]ctrl.Request, 0, len(list.Items))
		for i := range list.Items {
			reqs = append(reqs, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: list.Items[i].Name},
			})
		}
		return reqs
	})
}
