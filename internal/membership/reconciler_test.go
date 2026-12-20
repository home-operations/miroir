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
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
	"github.com/home-operations/miroir/internal/constants"
	"github.com/home-operations/miroir/internal/nodemap"
)

// Pool names used across this package's tests.
const (
	poolDefault = "default"
	poolFast    = "fast"
)

const nodeC = "node-c"

// storageNode is a node-map entry with one default pool of the given
// backend — the pre-multi-pool shape most tests exercise.
func storageNode(backend miroirv1alpha1.BackendType) nodemap.Node {
	return storageNodeAt(backend, "")
}

func storageNodeAt(backend miroirv1alpha1.BackendType, address string) nodemap.Node {
	return nodemap.Node{
		Address: address,
		Pools:   map[string]nodemap.Pool{poolDefault: {Backend: backend}},
	}
}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := miroirv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

//nolint:unparam // future tests will vary the name
func node(name, ip string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{
			{Type: corev1.NodeInternalIP, Address: ip},
		}},
	}
}

// replicatedVol is a 2-replica volume on node-a+node-b with an
// operator-added node-c entry awaiting completion.
func replicatedVol() *miroirv1alpha1.MiroirVolume {
	return &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-1",
			Finalizers: []string{
				constants.FinalizerPrefix + "node-a",
				constants.FinalizerPrefix + "node-b",
			},
		},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 1 << 30,
			DRBD:      &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: "node-a", Backend: miroirv1alpha1.BackendZFS, NodeID: 0, Address: "192.168.1.41"},
				{Node: "node-b", Backend: miroirv1alpha1.BackendZFS, NodeID: 1, Address: "192.168.1.42"},
				{Node: nodeC, Backend: miroirv1alpha1.BackendZFS},
			},
		},
	}
}

// reconcile runs a pass and the one its status.nodeIDs patch brings.
//
//nolint:unparam // future tests will vary the name
func reconcile(t *testing.T, r *Reconciler, name string) {
	t.Helper()
	for range 2 {
		reconcilePass(t, r, name)
	}
}

//nolint:unparam // future tests will vary the name
func reconcilePass(t *testing.T, r *Reconciler, name string) {
	t.Helper()
	if _, err := r.Reconcile(t.Context(),
		ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
		t.Fatal(err)
	}
}

//nolint:unparam // future tests will vary the name
func get(t *testing.T, r *Reconciler, name string) *miroirv1alpha1.MiroirVolume {
	t.Helper()
	got := &miroirv1alpha1.MiroirVolume{}
	if err := r.Get(t.Context(), types.NamespacedName{Name: name}, got); err != nil {
		t.Fatal(err)
	}
	return got
}

// An added entry naming no pool inherits the volume's pool — its diskful
// legs are uniform by construction — and resolves the backend from that
// pool on its node.
func TestCompletesAddedReplicaInheritsVolumePool(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas[0].Pool = poolFast
	v.Spec.Replicas[1].Pool = poolFast
	v.Spec.Replicas[2].Backend = "" // bare {node} add
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: {Pools: map[string]nodemap.Pool{
			poolDefault: {Backend: miroirv1alpha1.BackendLVMThin},
			poolFast:    {Backend: miroirv1alpha1.BackendZFS},
		}},
	}}

	reconcile(t, r, "pvc-1")

	rep := get(t, r, "pvc-1").Spec.Replicas[2]
	if rep.Pool != poolFast || rep.Backend != miroirv1alpha1.BackendZFS || rep.Address != addrC {
		t.Fatalf("entry must inherit the volume's pool and resolve its backend: %+v", rep)
	}
}

// An added entry naming a pool other than the volume's is a permanent
// placement error (snapshots and restores are pool-local): the entry
// stays incomplete.
func TestCompleteRejectsCrossPoolReplica(t *testing.T) {
	v := replicatedVol() // existing replicas live in the default pool
	v.Spec.Replicas[2].Pool = poolFast
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: {Pools: map[string]nodemap.Pool{
			poolDefault: {Backend: miroirv1alpha1.BackendLVMThin},
			poolFast:    {Backend: miroirv1alpha1.BackendZFS},
		}},
	}}

	reconcile(t, r, "pvc-1")

	if rep := get(t, r, "pvc-1").Spec.Replicas[2]; rep.Address != "" {
		t.Fatalf("cross-pool entry must stay incomplete: %+v", rep)
	}
}

// An added entry whose (inherited) pool the node does not carry is a
// permanent placement error: the entry stays incomplete.
func TestCompleteRejectsUnknownPool(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas[0].Pool = "nvme"
	v.Spec.Replicas[1].Pool = "nvme"
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNode(miroirv1alpha1.BackendLVMThin), // default pool only
	}}

	reconcile(t, r, "pvc-1")

	if rep := get(t, r, "pvc-1").Spec.Replicas[2]; rep.Address != "" {
		t.Fatalf("entry with an unknown pool must stay incomplete: %+v", rep)
	}
}

func TestCompletesAddedReplica(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(replicatedVol(), node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNode(miroirv1alpha1.BackendLVMThin),
	}}

	reconcile(t, r, "pvc-1")

	got := get(t, r, "pvc-1")
	rep := got.Spec.Replicas[2]
	if rep.NodeID != 2 || rep.Address != addrC {
		t.Fatalf("entry not completed: %+v", rep)
	}
	if !rep.FullSync {
		t.Fatal("late joiner must be marked FullSync — day0 seeding it corrupts data")
	}
	// The node map, not the operator's edit, decides the backend.
	if rep.Backend != miroirv1alpha1.BackendLVMThin {
		t.Fatalf("backend not taken from the node map: %s", rep.Backend)
	}
	if !slices.Contains(got.Finalizers, constants.FinalizerPrefix+nodeC) {
		t.Fatal("teardown finalizer missing for the added node")
	}
}

// An address override in the node map completes the entry without a Node
// object: the override needs no InternalIP lookup, so a node whose kubelet
// has not posted addresses yet still joins.
func TestCompletesAddedReplicaWithAddressOverride(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(replicatedVol()). // no node-c Node object
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNodeAt(miroirv1alpha1.BackendLVMThin, "10.0.100.43"),
	}}

	reconcile(t, r, "pvc-1")

	if got := get(t, r, "pvc-1").Spec.Replicas[2]; got.Address != "10.0.100.43" {
		t.Fatalf("entry not completed with the override address: %+v", got)
	}
}

func TestReusesLowestFreeNodeID(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas[1].NodeID = 2 // id 1 was freed by an earlier removal
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNode(miroirv1alpha1.BackendZFS),
	}}

	reconcile(t, r, "pvc-1")

	if got := get(t, r, "pvc-1").Spec.Replicas[2]; got.NodeID != 1 {
		t.Fatalf("NodeID = %d, want lowest free id 1", got.NodeID)
	}
}

// A diskless tie-breaker entry completes with NodeID/Address only: no
// backend (it never provisions one) and no FullSync (nothing to sync).
func TestCompletesDisklessReplica(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas[2].Diskless = true
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNode(miroirv1alpha1.BackendZFS),
	}}

	reconcile(t, r, "pvc-1")

	rep := get(t, r, "pvc-1").Spec.Replicas[2]
	if rep.NodeID != 2 || rep.Address != addrC {
		t.Fatalf("diskless entry not completed: %+v", rep)
	}
	if rep.Backend != "" {
		t.Fatalf("diskless entry must not get a backend: %+v", rep)
	}
	if rep.FullSync {
		t.Fatal("diskless entry must not be marked FullSync — it has no data to sync")
	}
}

func TestUnknownNodeLeavesSpecUntouched(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(replicatedVol()).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}} // node-c not a storage node

	reconcile(t, r, "pvc-1")

	if got := get(t, r, "pvc-1").Spec.Replicas[2]; got.Address != "" {
		t.Fatalf("must not complete an entry for a non-storage node: %+v", got)
	}
}

// One entry that cannot be placed must not hold up the volume's other
// entries, and must not pin a finalizer no agent would release.
func TestBadReplicaEntryDoesNotBlockClientLeg(t *testing.T) {
	v := replicatedVol() // node-c is not a storage node
	v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: nodeBergen}}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeBergen, addrBergen)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

	reconcile(t, r, "pvc-1")

	got := get(t, r, "pvc-1")
	if got.Spec.Replicas[2].Address != "" {
		t.Fatalf("must not complete an entry for a non-storage node: %+v", got.Spec.Replicas[2])
	}
	if got.Spec.Clients[0].Address != addrBergen {
		t.Fatalf("client leg not completed: %+v", got.Spec.Clients[0])
	}
	if slices.Contains(got.Finalizers, constants.FinalizerPrefix+nodeC) {
		t.Fatal("an uncompleted entry must not get a teardown finalizer")
	}
}

// An address conflict is a topology misconfiguration, not a transient:
// Reconcile must stop without an error (no backoff retries) — the
// MiroirNode watch re-triggers it when the operator resolves the clash.
func TestConflictedNodeStopsWithoutRequeue(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(replicatedVol()).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: {
			Address:         "10.0.100.9",
			AddressConflict: true,
			Pools:           map[string]nodemap.Pool{poolDefault: {Backend: miroirv1alpha1.BackendZFS}},
		},
	}}

	if _, err := r.Reconcile(t.Context(),
		ctrl.Request{NamespacedName: types.NamespacedName{Name: volPvc1}}); err != nil {
		t.Fatalf("an address conflict must not requeue with backoff, got %v", err)
	}
	if got := get(t, r, volPvc1).Spec.Replicas[2]; got.Address != "" {
		t.Fatalf("entry must stay incomplete: %+v", got)
	}
}

// A replica on a real storage node whose Node object is not ready yet
// (unregistered, or InternalIP not posted) is transient: Reconcile must
// return an error so it requeues. A Node gaining its InternalIP does not
// wake this generation-filtered controller, so swallowing the error would
// wedge the entry at Address="" until the next spec edit.
func TestRequeuesWhenNodeNotReady(t *testing.T) {
	cases := map[string]*corev1.Node{
		"node not registered":     nil,
		"node without InternalIP": {ObjectMeta: metav1.ObjectMeta{Name: nodeC}},
	}
	for name, n := range cases {
		t.Run(name, func(t *testing.T) {
			objs := []client.Object{replicatedVol()}
			if n != nil {
				objs = append(objs, n)
			}
			c := fake.NewClientBuilder().WithScheme(newScheme(t)).
				WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
				WithObjects(objs...).Build()
			r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
				nodeC: storageNode(miroirv1alpha1.BackendZFS),
			}}

			if _, err := r.Reconcile(t.Context(),
				ctrl.Request{NamespacedName: types.NamespacedName{Name: "pvc-1"}}); err == nil {
				t.Fatal("transient completion failure must return an error to requeue")
			}
			if got := get(t, r, "pvc-1").Spec.Replicas[2]; got.Address != "" {
				t.Fatalf("entry must stay incomplete: %+v", got)
			}
		})
	}
}

func TestIgnoresUnreplicatedVolume(t *testing.T) {
	v := replicatedVol()
	v.Spec.DRBD = nil
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNode(miroirv1alpha1.BackendZFS),
	}}

	reconcile(t, r, "pvc-1")

	if got := get(t, r, "pvc-1").Spec.Replicas[2]; got.Address != "" {
		t.Fatalf("membership changes need a replication layer: %+v", got)
	}
}

// A client leg completes like a replica — node id unique across replicas
// and clients, address from the Node object — but needs no node-map entry:
// any node running an agent can consume remotely.
func TestCompletesClientLeg(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas = v.Spec.Replicas[:2] // both complete
	v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: nodeBergen}}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeBergen, addrBergen)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}} // bergen is not a storage node

	reconcile(t, r, "pvc-1")

	got := get(t, r, "pvc-1")
	cl := got.Spec.Clients[0]
	if cl.NodeID != 2 || cl.Address != addrBergen {
		t.Fatalf("client leg not completed: %+v", cl)
	}
	if !slices.Contains(got.Finalizers, constants.FinalizerPrefix+nodeBergen) {
		t.Fatal("teardown finalizer missing for the client node")
	}
}

// Client node ids must never collide with replica ids — the id allocator
// scans both lists.
func TestClientLegNodeIDSkipsReplicaIDs(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas = v.Spec.Replicas[:2]
	v.Spec.Replicas[1].NodeID = 2 // hole at 1, high id in use
	v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: nodeBergen}}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeBergen, addrBergen)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

	reconcile(t, r, "pvc-1")

	if got := get(t, r, "pvc-1").Spec.Clients[0]; got.NodeID != 1 {
		t.Fatalf("client must take the lowest free id (1), got %d", got.NodeID)
	}
}

// A leg back on its node gets the id it last held there while that id is
// free, not the lowest free one: its peers can still hold the node under
// the old id, and DRBD refuses the same node name under a second one.
func TestReturningLegKeepsItsNodeID(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record map[string]int32
		want   int32
	}{
		{"its recorded id is free", map[string]int32{nodeBergen: 4}, 4},
		{"another leg holds its recorded id", map[string]int32{nodeBergen: 1}, 2},
		{"no record", nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := replicatedVol()
			v.Spec.Replicas = v.Spec.Replicas[:2]
			v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: nodeBergen}}
			v.Status.NodeIDs = tc.record
			c := fake.NewClientBuilder().WithScheme(newScheme(t)).
				WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
				WithObjects(v, node(nodeBergen, addrBergen)).
				Build()
			r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

			reconcile(t, r, "pvc-1")

			got := get(t, r, "pvc-1")
			if id := got.Spec.Clients[0].NodeID; id != tc.want {
				t.Fatalf("NodeID = %d, want %d", id, tc.want)
			}
			want := map[string]int32{nodeA: 0, nodeB: 1, nodeBergen: tc.want}
			if !maps.Equal(got.Status.NodeIDs, want) {
				t.Fatalf("status.nodeIDs = %v, want %v", got.Status.NodeIDs, want)
			}
		})
	}
}

// A completed leg can leave before a later write lands, so its id must be
// on record before the completion is visible.
func TestNodeIDIsRecordedBeforeTheLegCompletes(t *testing.T) {
	bareClient := func() *miroirv1alpha1.MiroirVolume {
		v := replicatedVol()
		v.Spec.Replicas = v.Spec.Replicas[:2]
		v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: nodeBergen}}
		v.Status.NodeIDs = map[string]int32{nodeA: 0, nodeB: 1}
		return v
	}

	t.Run("the record lands a pass ahead of the completion", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(newScheme(t)).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
			WithObjects(bareClient(), node(nodeBergen, addrBergen)).
			Build()
		r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

		reconcilePass(t, r, volPvc1)
		got := get(t, r, volPvc1)
		if got.Spec.Clients[0].Address != "" {
			t.Fatalf("leg completed in the pass that records its id: %+v", got.Spec.Clients[0])
		}
		if id, ok := got.Status.NodeIDs[nodeBergen]; !ok || id != 2 {
			t.Fatalf("status.nodeIDs = %v, want bergen at 2", got.Status.NodeIDs)
		}

		reconcilePass(t, r, volPvc1)
		if cl := get(t, r, volPvc1).Spec.Clients[0]; cl.Address == "" || cl.NodeID != 2 {
			t.Fatalf("leg must complete under its recorded id: %+v", cl)
		}
	})

	t.Run("a record that cannot be written holds the completion back", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(newScheme(t)).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
			WithObjects(bareClient(), node(nodeBergen, addrBergen)).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
					return errors.New("status patch refused")
				},
			}).
			Build()
		r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

		if _, err := r.Reconcile(t.Context(),
			ctrl.Request{NamespacedName: types.NamespacedName{Name: volPvc1}}); err == nil {
			t.Fatal("a failed record must return an error to requeue")
		}
		if cl := get(t, r, volPvc1).Spec.Clients[0]; cl.Address != "" {
			t.Fatalf("leg completed without a record of its id: %+v", cl)
		}
	})
}

// The record outlives a leg's removal, which is what lets the leg return
// to its id, and gives up an id once another node holds it.
func TestNodeIDRecordKeepsDepartedLegs(t *testing.T) {
	v := replicatedVol()
	v.Spec.Replicas = v.Spec.Replicas[:2]
	v.Status.NodeIDs = map[string]int32{nodeBergen: 4, nodeC: 1}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

	reconcile(t, r, "pvc-1")

	want := map[string]int32{nodeA: 0, nodeB: 1, nodeBergen: 4}
	if got := get(t, r, "pvc-1").Status.NodeIDs; !maps.Equal(got, want) {
		t.Fatalf("status.nodeIDs = %v, want %v", got, want)
	}
}

// Two legs completed in one pass must get distinct node ids: the second
// scan relies on the first entry's in-place completion being visible.
func TestCompletesReplicaAndClientWithDistinctIDs(t *testing.T) {
	v := replicatedVol() // node-c replica entry still bare
	v.Spec.Clients = []miroirv1alpha1.VolumeClient{{Node: "bergen"}}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, node(nodeC, addrC), node(nodeBergen, addrBergen)).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{
		nodeC: storageNode(miroirv1alpha1.BackendZFS),
	}}

	reconcile(t, r, "pvc-1")

	got := get(t, r, "pvc-1")
	rep, cl := got.Spec.Replicas[2], got.Spec.Clients[0]
	if rep.Address == "" || cl.Address == "" {
		t.Fatalf("both legs must complete in one pass: %+v / %+v", rep, cl)
	}
	if rep.NodeID == cl.NodeID {
		t.Fatalf("legs completed in one pass must get distinct node ids, both got %d", rep.NodeID)
	}
}

// boundPV is the PV the provisioner created for a volume of the same
// name, bound to a claim.
func boundPV(volName, ns, claim string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volName},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: claim},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       constants.DriverName,
					VolumeHandle: volName,
				},
			},
		},
	}
}

// A volume created before the provisioner passed PVC metadata gets its
// PVC-ref labels backfilled from the PV's claimRef — unreplicated volumes
// too, so the backfill must run before the membership gate.
func TestBackfillsPVCRefFromPV(t *testing.T) {
	v := replicatedVol()
	v.Spec.DRBD = nil
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		WithObjects(v, boundPV("pvc-1", "media", "config-jellyfin")).
		Build()
	r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

	reconcile(t, r, "pvc-1")

	got := get(t, r, "pvc-1")
	if got.Labels[constants.LabelPVCName] != "config-jellyfin" ||
		got.Labels[constants.LabelPVCNamespace] != "media" {
		t.Fatalf("PVC-ref labels not backfilled from the PV claimRef: %v", got.Labels)
	}
}

// No PV, a foreign driver's PV, or a claim name that overflows a label
// value all leave the volume unlabeled without erroring the reconcile.
func TestBackfillSkipsUnusablePVs(t *testing.T) {
	foreign := boundPV("pvc-1", "media", "config-jellyfin")
	foreign.Spec.CSI.Driver = "other.example.com"
	long := boundPV("pvc-1", "media", strings.Repeat("x", 64))
	for name, pv := range map[string]*corev1.PersistentVolume{
		"missing PV": nil, "foreign driver": foreign, "overlong claim name": long,
	} {
		t.Run(name, func(t *testing.T) {
			v := replicatedVol()
			v.Spec.DRBD = nil
			b := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(v)
			if pv != nil {
				b = b.WithObjects(pv)
			}
			c := b.Build()
			r := &Reconciler{Client: c, PVs: c, Nodes: nodemap.Map{}}

			reconcile(t, r, "pvc-1")

			if labels := get(t, r, "pvc-1").Labels; len(labels) != 0 {
				t.Fatalf("volume must stay unlabeled: %v", labels)
			}
		})
	}
}
