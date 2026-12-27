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

package csi

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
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

const (
	nodeA      = "node-a"
	nodeB      = "node-b"
	nodeC      = "node-c"
	addrA      = "192.168.1.41"
	addrB      = "192.168.1.42"
	addrC      = "192.168.1.43"
	volPvc1    = "pvc-1"
	volMissing = "missing"
	paramTrue  = "true"
	paramFalse = "false"
	volSrc     = "pvc-src"
	volNew     = "pvc-new"
	snapSnap1  = "snap-1"
	// Replica addresses captured at the source volume's creation; the
	// restore path re-resolves them against the live Nodes.
	staleAddrA = "10.0.0.1"
	staleAddrB = "10.0.0.2"
)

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

var testNodes = nodemap.Map{
	nodeA: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin, Device: "/dev/disk/by-partlabel/r-miroir"}),
	nodeB: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendZFS, ZFSDataset: "data-pool/miroir"}),
}

// storageNode is a node-map entry with the given config as its single
// default pool — the pre-multi-pool shape most tests exercise.
func storageNode(pool nodemap.Pool) nodemap.Node {
	return nodemap.Node{Pools: map[string]nodemap.Pool{poolDefault: pool}}
}

// readyOnGet flips a created volume to Ready, simulating the agent.
// NB: depends on the fake client returning the same object pointer.
func readyOnGet(s *runtime.Scheme, objs ...client.Object) client.WithWatch {
	return fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}, &miroirv1alpha1.MiroirSnapshot{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if vol, ok := obj.(*miroirv1alpha1.MiroirVolume); ok {
					vol.Status.Phase = miroirv1alpha1.VolumeReady
				}
				return nil
			},
		}).
		Build()
}

// degradedOnGet flips a created volume to Degraded, simulating a replicated
// volume whose primary is UpToDate while a secondary still runs its initial
// sync. NB: depends on the fake client returning the same object pointer.
func degradedOnGet(s *runtime.Scheme) client.WithWatch {
	return fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}, &miroirv1alpha1.MiroirSnapshot{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if vol, ok := obj.(*miroirv1alpha1.MiroirVolume); ok {
					vol.Status.Phase = miroirv1alpha1.VolumeDegraded
					if vol.Status.PerNode == nil {
						vol.Status.PerNode = map[string]miroirv1alpha1.ReplicaStatus{}
					}
					for _, rep := range vol.Spec.DiskfulReplicas() {
						vol.Status.PerNode[rep.Node] = miroirv1alpha1.ReplicaStatus{
							LastProbedAt: probeTime(0),
						}
					}
				}
				return nil
			},
		}).
		Build()
}

func volCaps() []*csi.VolumeCapability {
	return []*csi.VolumeCapability{{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{
			Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		},
	}}
}

func TestCreateVolumePlacesOnPreferredNode(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Preferred: []*csi.Topology{
				{Segments: map[string]string{constants.TopologyKey: nodeA}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Volume.VolumeId != volPvc1 || resp.Volume.CapacityBytes != 5<<30 {
		t.Fatalf("unexpected volume %+v", resp.Volume)
	}
	if got := resp.Volume.AccessibleTopology[0].Segments[constants.TopologyKey]; got != nodeA {
		t.Fatalf("expected placement on node-a, got %s", got)
	}

	// The CR must exist with the right backend for the chosen node.
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volPvc1}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.Replicas[0].Backend != miroirv1alpha1.BackendLVMThin {
		t.Fatalf("expected lvmthin backend, got %s", vol.Spec.Replicas[0].Backend)
	}
}

func TestCreateVolumeIdempotent(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}
	req := &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
	}

	if _, err := c.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateVolume(t.Context(), req); err != nil {
		t.Fatalf("second identical CreateVolume must succeed: %v", err)
	}

	req.CapacityRange = &csi.CapacityRange{RequiredBytes: 6 << 30}
	_, err := c.CreateVolume(t.Context(), req)
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("size mismatch must be ALREADY_EXISTS, got %v", err)
	}
}

// Requested sizes align up to the 512-byte sector before they are stored or
// compared anywhere: LVM refuses misaligned sizes outright (#413).
func TestCreateVolumeAlignsSizeToSector(t *testing.T) {
	cases := []struct {
		name     string
		rng      *csi.CapacityRange
		wantCode codes.Code
		wantSize int64
	}{
		{"misaligned required rounds up", &csi.CapacityRange{RequiredBytes: 1<<30 + 1}, codes.OK, 1<<30 + 512},
		{"aligned required unchanged", &csi.CapacityRange{RequiredBytes: 1 << 30, LimitBytes: 1 << 30}, codes.OK, 1 << 30},
		{"rounded size exceeds limit", &csi.CapacityRange{RequiredBytes: 1<<30 + 1, LimitBytes: 1<<30 + 1}, codes.OutOfRange, 0},
		{"limit-only rounds down", &csi.CapacityRange{LimitBytes: 1<<30 - 1}, codes.OK, 1<<30 - 512},
		{"limit-only below sector size", &csi.CapacityRange{LimitBytes: 100}, codes.OutOfRange, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newScheme(t)
			c := &Controller{Client: readyOnGet(s), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

			resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
				Name:               volPvc1,
				VolumeCapabilities: volCaps(),
				CapacityRange:      tc.rng,
			})
			if status.Code(err) != tc.wantCode {
				t.Fatalf("code = %v, want %v (err %v)", status.Code(err), tc.wantCode, err)
			}
			if tc.wantCode != codes.OK {
				return
			}
			if resp.Volume.CapacityBytes != tc.wantSize {
				t.Fatalf("capacity = %d, want %d", resp.Volume.CapacityBytes, tc.wantSize)
			}
			vol := &miroirv1alpha1.MiroirVolume{}
			if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volPvc1}, vol); err != nil {
				t.Fatal(err)
			}
			if vol.Spec.SizeBytes != tc.wantSize {
				t.Fatalf("spec size = %d, want %d", vol.Spec.SizeBytes, tc.wantSize)
			}
		})
	}
}

// A CR created before the controller aligned sizes still holds the raw
// misaligned request (wedged on lvmthin, healthy on zfs/loopfile). The
// idempotent retry must adopt it as the same request and grow its spec to
// the aligned size so a wedged agent's lvcreate finally succeeds.
func TestCreateVolumeAdoptsPreAlignmentCR(t *testing.T) {
	s := newScheme(t)
	existing := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 1<<30 + 1,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	c := &Controller{Client: readyOnGet(s, existing), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 1<<30 + 1},
	})
	if err != nil {
		t.Fatalf("retry of the same misaligned request must adopt the CR: %v", err)
	}
	if resp.Volume.CapacityBytes != 1<<30+512 {
		t.Fatalf("capacity = %d, want %d", resp.Volume.CapacityBytes, 1<<30+512)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volPvc1}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.SizeBytes != 1<<30+512 {
		t.Fatalf("existing spec must grow to the aligned size, got %d", vol.Spec.SizeBytes)
	}
}

func TestCreateVolumeSucceedsWhenDegraded(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: degradedOnGet(s), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	// Degraded means the primary is UpToDate and serving; CreateVolume must
	// return without waiting for the secondary's initial sync.
	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if err != nil {
		t.Fatalf("Degraded volume must provision successfully: %v", err)
	}
	if resp.Volume.VolumeId != volPvc1 {
		t.Fatalf("unexpected volume %+v", resp.Volume)
	}
}

func rwxCaps() []*csi.VolumeCapability {
	return []*csi.VolumeCapability{{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "xfs"}},
		AccessMode: &csi.VolumeCapability_AccessMode{
			Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
		},
	}}
}

func TestCreateVolumeRWXSetsExport(t *testing.T) {
	s := newScheme(t)
	// Node objects back the replication-address resolution place() runs
	// for the 2-replica placement.
	c := &Controller{
		Client:           readyOnGet(s, nodeObj(nodeA, addrA), nodeObj(nodeB, addrB)),
		Nodes:            testNodes,
		ProvisionTimeout: 2 * time.Second,
		RWXEnabled:       true,
		DRBDPortBase:     7000,
	}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: rwxCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if err != nil {
		t.Fatal(err)
	}
	// An RWX PV carries no node affinity — consumers mount NFS from any node.
	if len(resp.Volume.AccessibleTopology) != 0 {
		t.Fatalf("RWX volume must have no accessible topology, got %v", resp.Volume.AccessibleTopology)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volPvc1}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.Export == nil || vol.Spec.Export.FSType != "xfs" {
		t.Fatalf("expected export spec fsType=xfs, got %+v", vol.Spec.Export)
	}
	// NFS consumers must never grow DRBD client legs: the remote-access
	// flag stays unset on export volumes even though the class default is
	// on, closing every client-leg path.
	if vol.Spec.AllowRemoteAccess {
		t.Fatal("export volumes must not capture allowRemoteAccess")
	}
}

func TestCreateVolumeRejectsRWXSingleReplica(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, RWXEnabled: true}

	// RWX needs a second replica node for the gateway to fail over to.
	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: rwxCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "1"},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("single-replica RWX must be rejected, got %v", err)
	}
}

func TestCreateVolumeRejectsRWXBlock(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name: volPvc1,
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			},
		}},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("RWX block must be rejected, got %v", err)
	}
}

func TestCreateVolumeRejectsRWXLastManStanding(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, RWXEnabled: true, DRBDPortBase: 7000}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: rwxCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2", constants.ParamQuorum: "last-man-standing"},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("RWX with last-man-standing quorum must be rejected, got %v", err)
	}
}

// With no gateway configured an RWX volume would carry a spec.export no
// reconciler ever serves; the request must fail at provision time instead.
// FailedPrecondition, not InvalidArgument: provisioning self-heals on retry
// once the gateway is enabled.
func TestCreateVolumeRejectsRWXWhenDisabled(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, DRBDPortBase: 7000}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: rwxCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RWX with the gateway disabled must be rejected with FailedPrecondition, got %v", err)
	}
}

// Confirming RWX access against a volume provisioned without an export
// gateway would promise access the mount path cannot deliver.
func TestValidateVolumeCapabilitiesRWXMismatch(t *testing.T) {
	s := newScheme(t)
	vol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 1 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA}},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(vol).Build()
	c := &Controller{Client: cl, Nodes: testNodes}

	resp, err := c.ValidateVolumeCapabilities(t.Context(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           volPvc1,
		VolumeCapabilities: rwxCaps(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Confirmed != nil {
		t.Fatalf("RWX must not be confirmed for a non-export volume, got %+v", resp.Confirmed)
	}
	if resp.Message == "" {
		t.Fatal("expected a rejection message")
	}
}

func TestDeleteVolumeIdempotent(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes}

	if _, err := c.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: "nope"}); err != nil {
		t.Fatalf("deleting absent volume must succeed: %v", err)
	}
}

func nodeObj(name, ip string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: ip}},
		},
	}
}

func TestCreateVolumeReplicated(t *testing.T) {
	s := newScheme(t)
	c := &Controller{
		Client:           readyOnGet(s, nodeObj(nodeA, addrA), nodeObj(nodeB, "192.168.1.42")),
		Nodes:            testNodes,
		ProvisionTimeout: 2 * time.Second,
	}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-r1",
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters: map[string]string{
			constants.ParamReplicas: "2",
			constants.ParamQuorum:   string(miroirv1alpha1.QuorumLastManStanding),
			// Strict locality: this test asserts the affinity-carrying path.
			constants.ParamAllowRemoteAccess: paramFalse,
		},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Preferred: []*csi.Topology{
				{Segments: map[string]string{constants.TopologyKey: nodeB}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Volume.AccessibleTopology) != 2 {
		t.Fatalf("topology must cover both replica nodes: %+v", resp.Volume.AccessibleTopology)
	}

	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-r1"}, vol); err != nil {
		t.Fatal(err)
	}
	if len(vol.Spec.Replicas) != 2 {
		t.Fatalf("replicas = %d", len(vol.Spec.Replicas))
	}
	// Scheduler preference first → node-b is replicas[0] (the GI winner).
	if vol.Spec.Replicas[0].Node != nodeB || vol.Spec.Replicas[0].NodeID != 0 {
		t.Fatalf("unexpected first replica %+v", vol.Spec.Replicas[0])
	}
	if vol.Spec.Replicas[0].Address != "192.168.1.42" ||
		vol.Spec.Replicas[1].Address != addrA {
		t.Fatalf("InternalIPs not resolved: %+v", vol.Spec.Replicas)
	}
	if vol.Spec.DRBD == nil || vol.Spec.DRBD.Port != 7000 {
		t.Fatalf("unexpected DRBD allocation %+v", vol.Spec.DRBD)
	}
	if vol.Spec.QuorumPolicy != miroirv1alpha1.QuorumLastManStanding {
		t.Fatalf("quorum = %s", vol.Spec.QuorumPolicy)
	}
	if len(vol.Finalizers) != 2 {
		t.Fatalf("want per-node finalizers, got %v", vol.Finalizers)
	}

	// A second volume gets the next minor/port.
	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-r2",
		VolumeCapabilities: volCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
	}); err != nil {
		t.Fatal(err)
	}
	vol2 := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-r2"}, vol2); err != nil {
		t.Fatal(err)
	}
	if vol2.Spec.DRBD.Port != 7001 {
		t.Fatalf("allocator must advance: %+v", vol2.Spec.DRBD)
	}
}

// The peer secret stays out of the spec, but only once all agents can
// derive it.
func TestCreateVolumePeerSecret(t *testing.T) {
	const volName = "pvc-secret"
	storageNode := func(name, keyID string) *miroirv1alpha1.MiroirNode {
		return &miroirv1alpha1.MiroirNode{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: miroirv1alpha1.MiroirNodeSpec{Pools: []miroirv1alpha1.MiroirNodePool{
				{Name: miroirv1alpha1.DefaultPoolName, LVMThin: &miroirv1alpha1.LVMThinPool{}},
			}},
			Status: miroirv1alpha1.MiroirNodeStatus{DRBDKeyID: keyID},
		}
	}
	for _, tt := range []struct {
		name    string
		keyID   string
		derived bool
	}{
		{name: "derived when all agents hold the key", keyID: "id-1", derived: true},
		{name: "in the spec while an agent does not"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := &Controller{
				Client: interceptor.NewClient(readyOnGet(newScheme(t), nodeObj(nodeA, addrA),
					nodeObj(nodeB, "192.168.1.42"), storageNode(nodeA, "id-1"), storageNode(nodeB, tt.keyID)),
					interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch,
						obj client.Object, opts ...client.CreateOption) error {
						co := (&client.CreateOptions{}).ApplyOptions(opts)
						if co.FieldValidation != metav1.FieldValidationStrict {
							t.Errorf("fieldValidation = %q; an outdated CRD would drop derivedSecret", co.FieldValidation)
						}
						return c.Create(ctx, obj, opts...)
					}}),
				Nodes:            testNodes,
				ProvisionTimeout: 2 * time.Second,
			}
			if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
				Name:               volName,
				VolumeCapabilities: volCaps(),
				Parameters:         map[string]string{constants.ParamReplicas: "2"},
			}); err != nil {
				t.Fatal(err)
			}
			vol := &miroirv1alpha1.MiroirVolume{}
			if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volName}, vol); err != nil {
				t.Fatal(err)
			}
			d := vol.Spec.DRBD
			if d.DerivedSecret != tt.derived || (len(d.SharedSecret) == 48) == tt.derived {
				t.Fatalf("derivedSecret = %v with a %d-character sharedSecret", d.DerivedSecret, len(d.SharedSecret))
			}
		})
	}
}

// A node map address override pins that replica's endpoint; a node without
// one still falls back to its InternalIP — both can appear in one volume.
func TestCreateVolumeReplicatedAddressOverride(t *testing.T) {
	s := newScheme(t)
	nodes := maps.Clone(testNodes)
	entry := nodes[nodeB]
	entry.Address = "10.0.100.42"
	nodes[nodeB] = entry
	c := &Controller{
		Client:           readyOnGet(s, nodeObj(nodeA, addrA), nodeObj(nodeB, addrB)),
		Nodes:            nodes,
		ProvisionTimeout: 2 * time.Second,
	}

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-ovr",
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Preferred: []*csi.Topology{
				{Segments: map[string]string{constants.TopologyKey: nodeB}},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-ovr"}, vol); err != nil {
		t.Fatal(err)
	}
	// node-b preferred → replicas[0]; its override wins, node-a falls back.
	if vol.Spec.Replicas[0].Address != "10.0.100.42" ||
		vol.Spec.Replicas[1].Address != addrA {
		t.Fatalf("override/fallback not applied: %+v", vol.Spec.Replicas)
	}
}

// tieBreakerController is a 3-node controller whose fake client flips
// created volumes to Ready, for exercising the auto-tie-breaker path.
func tieBreakerController(t *testing.T, autoTieBreaker bool) *Controller {
	t.Helper()
	return &Controller{
		Client: readyOnGet(newScheme(t),
			nodeObj(nodeA, addrA), nodeObj(nodeB, addrB), nodeObj(nodeC, addrC)),
		Nodes: nodemap.Map{
			nodeA: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
			nodeB: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendZFS, ZFSDataset: "data-pool/miroir"}),
			nodeC: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
		},
		ProvisionTimeout: 2 * time.Second,
		AutoTieBreaker:   autoTieBreaker,
	}
}

// A 2-replica volume with the default quorum (now freeze) gets a diskless
// tie-breaker on the spare node (#70).
func TestCreateVolumeAutoTieBreaker(t *testing.T) {
	c := tieBreakerController(t, true)

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-tb",
		VolumeCapabilities: volCaps(),
		Parameters: map[string]string{
			constants.ParamReplicas: "2",
			// Strict locality: this test asserts the affinity-carrying path.
			constants.ParamAllowRemoteAccess: paramFalse,
		},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Preferred: []*csi.Topology{
				{Segments: map[string]string{constants.TopologyKey: nodeA}},
				{Segments: map[string]string{constants.TopologyKey: nodeB}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Volume.AccessibleTopology) != 2 {
		t.Fatalf("topology must cover only diskful nodes: %+v", resp.Volume.AccessibleTopology)
	}

	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-tb"}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.QuorumPolicy != miroirv1alpha1.QuorumFreeze {
		t.Fatalf("default quorum must be freeze, got %s", vol.Spec.QuorumPolicy)
	}
	if len(vol.Spec.Replicas) != 3 {
		t.Fatalf("want 2 diskful + 1 tie-breaker, got %+v", vol.Spec.Replicas)
	}
	tb := vol.Spec.Replicas[2]
	if tb.Node != nodeC || !tb.Diskless || tb.NodeID != 2 || tb.Address != addrC {
		t.Fatalf("unexpected tie-breaker %+v", tb)
	}
	if tb.Backend != "" {
		t.Fatalf("tie-breaker must carry no backend: %+v", tb)
	}
	if len(vol.Finalizers) != 3 {
		t.Fatalf("tie-breaker node needs a teardown finalizer: %v", vol.Finalizers)
	}
}

// The diskless tie-breaker resolves its endpoint through the same path, so
// a node map override pins its replication address too.
func TestCreateVolumeAutoTieBreakerAddressOverride(t *testing.T) {
	c := tieBreakerController(t, true)
	withAddr := storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin})
	withAddr.Address = "10.0.100.44"
	c.Nodes.(nodemap.Map)[nodeC] = withAddr

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-tbo",
		VolumeCapabilities: volCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Preferred: []*csi.Topology{
				{Segments: map[string]string{constants.TopologyKey: nodeA}},
				{Segments: map[string]string{constants.TopologyKey: nodeB}},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-tbo"}, vol); err != nil {
		t.Fatal(err)
	}
	if tb := vol.Spec.Replicas[2]; tb.Node != nodeC || tb.Address != "10.0.100.44" {
		t.Fatalf("tie-breaker did not take the override address: %+v", tb)
	}
}

func TestCreateVolumeAutoTieBreakerSkips(t *testing.T) {
	cases := map[string]struct {
		controller *Controller
		params     map[string]string
	}{
		"opted out": {
			controller: tieBreakerController(t, false),
			params:     map[string]string{constants.ParamReplicas: "2"},
		},
		"last-man-standing": {
			controller: tieBreakerController(t, true),
			params: map[string]string{
				constants.ParamReplicas: "2",
				constants.ParamQuorum:   string(miroirv1alpha1.QuorumLastManStanding),
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := tc.controller.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
				Name:               "pvc-plain",
				VolumeCapabilities: volCaps(),
				Parameters:         tc.params,
			}); err != nil {
				t.Fatal(err)
			}
			vol := &miroirv1alpha1.MiroirVolume{}
			if err := tc.controller.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-plain"}, vol); err != nil {
				t.Fatal(err)
			}
			if len(vol.Spec.Replicas) != 2 {
				t.Fatalf("no tie-breaker expected: %+v", vol.Spec.Replicas)
			}
		})
	}
}

// With every storage node holding a replica there is nothing to place the
// tie-breaker on — the volume is created without one.
func TestCreateVolumeAutoTieBreakerNoSpareNode(t *testing.T) {
	c := tieBreakerController(t, true)
	c.Nodes = testNodes // node-a + node-b only

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-nospare",
		VolumeCapabilities: volCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
	}); err != nil {
		t.Fatal(err)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-nospare"}, vol); err != nil {
		t.Fatal(err)
	}
	if len(vol.Spec.Replicas) != 2 || vol.Spec.QuorumPolicy != miroirv1alpha1.QuorumFreeze {
		t.Fatalf("want 2 diskful freeze replicas, got %+v (quorum %s)",
			vol.Spec.Replicas, vol.Spec.QuorumPolicy)
	}
}

// A retried expand whose earlier attempt already patched the spec but
// timed out must keep waiting on realized sizes — returning success
// early lets kubelet no-op the filesystem grow against the old device
// size and record the PVC expanded while the fs stays small.
func TestControllerExpandRetryWaitsForRealization(t *testing.T) {
	s := newScheme(t)
	v := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 10 << 30, // a prior attempt already grew the spec
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
				{Node: nodeB, Backend: miroirv1alpha1.BackendZFS},
			},
		},
		Status: miroirv1alpha1.MiroirVolumeStatus{
			PerNode: map[string]miroirv1alpha1.ReplicaStatus{
				nodeA: {SizeBytes: 5 << 30},
				nodeB: {SizeBytes: 5 << 30},
			},
		},
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(v).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build(),
		ProvisionTimeout: time.Second,
	}

	_, err := c.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      volPvc1,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 10 << 30},
	})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("retry must wait for realization, got %v", err)
	}
}

func TestControllerExpandSucceedsOnceRealized(t *testing.T) {
	s := newScheme(t)
	v := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 10 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
			},
		},
		Status: miroirv1alpha1.MiroirVolumeStatus{
			PerNode: map[string]miroirv1alpha1.ReplicaStatus{
				nodeA: {SizeBytes: 10 << 30},
			},
		},
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(v).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build(),
		ProvisionTimeout: time.Second,
	}

	// The idempotent retry (spec already at size, devices realized).
	resp, err := c.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      volPvc1,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 10 << 30},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.CapacityBytes != 10<<30 {
		t.Fatalf("capacity = %d", resp.CapacityBytes)
	}

	// A stale smaller request must never shrink and reports the spec size.
	resp, err = c.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      volPvc1,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.CapacityBytes != 10<<30 {
		t.Fatalf("stale request must report the larger spec size, got %d", resp.CapacityBytes)
	}
}

// Expansion aligns like creation: lvextend refuses misaligned sizes (#413).
func TestControllerExpandAlignsSizeToSector(t *testing.T) {
	s := newScheme(t)
	v := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
		Status: miroirv1alpha1.MiroirVolumeStatus{
			PerNode: map[string]miroirv1alpha1.ReplicaStatus{
				nodeA: {SizeBytes: 6 << 30}, // already realized past the target
			},
		},
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(v).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build(),
		ProvisionTimeout: time.Second,
	}

	resp, err := c.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      volPvc1,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 5<<30 + 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.CapacityBytes != 5<<30+512 {
		t.Fatalf("capacity = %d, want %d", resp.CapacityBytes, 5<<30+512)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volPvc1}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.SizeBytes != 5<<30+512 {
		t.Fatalf("spec size = %d, want %d", vol.Spec.SizeBytes, 5<<30+512)
	}
}

// Restore copies the source's replica layout but must clean the entries:
// FullSync stripped (clones are byte-identical on every leg) and the
// replication addresses re-resolved from the live Node objects.
func TestCreateVolumeFromSnapshotCleansReplicas(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				// node-b joined after creation: FullSync stuck in the spec.
				{Node: nodeB, Backend: miroirv1alpha1.BackendZFS, NodeID: 1, Address: staleAddrB, FullSync: true},
			},
		},
	}
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{
				nodeA: miroirv1alpha1.SnapshotDone,
				nodeB: miroirv1alpha1.SnapshotDone,
			}},
	}
	cl := readyOnGet(s)
	for _, obj := range []client.Object{srcVol, srcSnap,
		nodeObj(nodeA, addrA), nodeObj(nodeB, addrB)} {
		if err := cl.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	for _, rep := range got.Spec.Replicas {
		if rep.FullSync {
			t.Fatalf("clone must not inherit FullSync: %+v", rep)
		}
	}
	if got.Spec.Replicas[0].Address != addrA || got.Spec.Replicas[1].Address != addrB {
		t.Fatalf("addresses must be re-resolved: %+v", got.Spec.Replicas)
	}
}

// A restore whose class names a different pool than the source's replicas
// is refused with a pointed message: CoW clones cannot cross pools.
func TestCreateVolumeFromSnapshotRefusesCrossPool(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, Pool: poolFast},
			},
		},
	}
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{nodeA: miroirv1alpha1.SnapshotDone}},
	}
	cl := readyOnGet(s)
	for _, obj := range []client.Object{srcVol, srcSnap} {
		if err := cl.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	// The class names no pool → default, but the source lives in poolFast.
	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-pool restore must be InvalidArgument, got %v", err)
	}
	if !strings.Contains(err.Error(), `pool "fast"`) {
		t.Fatalf("error must name the source pool: %v", err)
	}
}

// A clone re-resolves addresses through the node map, so an override that
// was configured after the source volume was created supersedes the stale
// address the source persisted.
func TestCreateVolumeFromSnapshotAddressOverride(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: "192.0.2.1"},
				{Node: nodeB, Backend: miroirv1alpha1.BackendZFS, NodeID: 1, Address: "192.0.2.2"},
			},
		},
	}
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{
				nodeA: miroirv1alpha1.SnapshotDone,
				nodeB: miroirv1alpha1.SnapshotDone,
			}},
	}
	cl := readyOnGet(s)
	for _, obj := range []client.Object{srcVol, srcSnap,
		nodeObj(nodeA, addrA), nodeObj(nodeB, addrB)} {
		if err := cl.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	nodes := maps.Clone(testNodes)
	entry := nodes[nodeA]
	entry.Address = "10.0.100.1"
	nodes[nodeA] = entry
	c := &Controller{Client: cl, ProvisionTimeout: 2 * time.Second, Nodes: nodes}

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas[0].Address != "10.0.100.1" || got.Spec.Replicas[1].Address != addrB {
		t.Fatalf("clone did not re-resolve through the override: %+v", got.Spec.Replicas)
	}
}

// A restore whose source gained a replica AFTER the snapshot was cut: the
// new node holds no local snapshot, so its clone leg must be marked
// FullSync (fresh backing, synced from a Done peer) instead of failing
// CreateFromSnapshot and flipping the clone to Failed.
func TestCreateVolumeFromSnapshotFullSyncsPostSnapshotReplica(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendZFS, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	// The snapshot captured only node-a Done; node-b was added afterward.
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{nodeA: miroirv1alpha1.SnapshotDone}},
	}
	cl := readyOnGet(s)
	for _, obj := range []client.Object{srcVol, srcSnap,
		nodeObj(nodeA, addrA), nodeObj(nodeB, addrB)} {
		if err := cl.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	byNode := map[string]miroirv1alpha1.Replica{}
	for _, r := range got.Spec.Replicas {
		byNode[r.Node] = r
	}
	if byNode[nodeA].FullSync {
		t.Fatalf("the Done seed leg must clone, not full-sync: %+v", byNode[nodeA])
	}
	if !byNode[nodeB].FullSync {
		t.Fatalf("the post-snapshot leg must full-sync (no local snapshot): %+v", byNode[nodeB])
	}
}

// reshapeController is a 3-node tie-breaker-enabled controller seeded
// with a restore source volume and its ready snapshot (Done on every
// diskful source leg).
func reshapeController(t *testing.T, srcVol *miroirv1alpha1.MiroirVolume) *Controller {
	t.Helper()
	done := map[string]miroirv1alpha1.SnapshotNodeState{}
	for _, rep := range srcVol.Spec.DiskfulReplicas() {
		done[rep.Node] = miroirv1alpha1.SnapshotDone
	}
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: srcVol.Name},
		Status: miroirv1alpha1.MiroirSnapshotStatus{
			ReadyToUse: true, SizeBytes: srcVol.Spec.SizeBytes, PerNode: done,
		},
	}
	cl := readyOnGet(newScheme(t),
		nodeObj(nodeA, addrA), nodeObj(nodeB, addrB), nodeObj(nodeC, addrC))
	for _, obj := range []client.Object{srcVol, srcSnap} {
		if err := cl.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	return &Controller{
		Client: cl,
		Nodes: nodemap.Map{
			nodeA: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
			nodeB: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
			nodeC: storageNode(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
		},
		ProvisionTimeout: 2 * time.Second,
		AutoTieBreaker:   true,
	}
}

// restoreReq is a snapshot-restore CreateVolume request for snapSnap1
// with the given replica count.
func restoreReq(replicas string) *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters:         map[string]string{constants.ParamReplicas: replicas},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	}
}

// Restoring an unreplicated source into a 2-replica class (issue #305):
// the source leg seeds (CoW clone, address resolved, id 0), the extra
// leg is placed elsewhere as a FullSync joiner, a tie-breaker completes
// quorum, and the volume is marked padded — the clone gains internal
// metadata only because every backing grows past the spec size.
func TestCreateVolumeRestoreExpandsUnreplicatedSource(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	c := reshapeController(t, srcVol)

	if _, err := c.CreateVolume(t.Context(), restoreReq("2")); err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.DRBD == nil {
		t.Fatal("the expanded restore must be born replicated")
	}
	if got.Spec.Source == nil || !got.Spec.Source.PadForMetadata {
		t.Fatalf("a boundary-crossing restore must be padded: %+v", got.Spec.Source)
	}
	diskful := got.Spec.DiskfulReplicas()
	if len(diskful) != 2 || len(got.Spec.Replicas) != 3 {
		t.Fatalf("want 2 diskful + tie-breaker, got %+v", got.Spec.Replicas)
	}
	seed := diskful[0]
	if seed.Node != nodeA || seed.FullSync || seed.NodeID != 0 || seed.Address != addrA {
		t.Fatalf("the source leg must seed with id 0 and a resolved address: %+v", seed)
	}
	joiner := diskful[1]
	if !joiner.FullSync || joiner.Node == nodeA || joiner.NodeID != 1 || joiner.Address == "" {
		t.Fatalf("the extra leg must full-sync elsewhere with id 1: %+v", joiner)
	}
	tb := got.Spec.Replicas[2]
	if !tb.Diskless || tb.NodeID != 2 || tb.Node == seed.Node || tb.Node == joiner.Node {
		t.Fatalf("unexpected tie-breaker %+v", tb)
	}
}

// Under WaitForFirstConsumer the scheduler usually selects the node the
// pod runs on — for a restore that is typically the seed's node, which
// joiner placement excludes. The kept leg satisfies that topology, so
// the restore must succeed with the joiner placed elsewhere instead of
// refusing (or pinning a rotation artifact, #258).
func TestCreateVolumeRestoreExpandTopologyOnSeedNode(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	c := reshapeController(t, srcVol)
	req := restoreReq("2")
	req.AccessibilityRequirements = &csi.TopologyRequirement{
		Preferred: []*csi.Topology{
			{Segments: map[string]string{constants.TopologyKey: nodeA}},
			{Segments: map[string]string{constants.TopologyKey: nodeB}},
		},
		Requisite: []*csi.Topology{
			{Segments: map[string]string{constants.TopologyKey: nodeA}},
		},
	}

	if _, err := c.CreateVolume(t.Context(), req); err != nil {
		t.Fatalf("topology on the seed node must be satisfied by the kept leg: %v", err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	diskful := got.Spec.DiskfulReplicas()
	if len(diskful) != 2 || diskful[0].Node != nodeA || diskful[1].Node == nodeA {
		t.Fatalf("want the seed kept and the joiner elsewhere, got %+v", diskful)
	}
}

// Restoring a replicated source into a 3-replica class: the source legs
// keep the ids their clone metadata is keyed by, the extra leg full-syncs
// under the next free id, and no padding applies (the source backings
// already carry internal metadata).
func TestCreateVolumeRestoreExpandsReplicatedSource(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	c := reshapeController(t, srcVol)

	if _, err := c.CreateVolume(t.Context(), restoreReq("3")); err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Source.PadForMetadata {
		t.Fatal("a replicated-source restore must not pad")
	}
	diskful := got.Spec.DiskfulReplicas()
	if len(diskful) != 3 || len(got.Spec.Replicas) != 3 {
		t.Fatalf("want exactly 3 diskful legs, got %+v", got.Spec.Replicas)
	}
	if diskful[0].NodeID != 0 || diskful[0].FullSync || diskful[0].Address != addrA ||
		diskful[1].NodeID != 1 || diskful[1].FullSync {
		t.Fatalf("source legs must keep their ids, not full-sync, and re-resolve addresses: %+v", diskful[:2])
	}
	if diskful[2].Node != nodeC || !diskful[2].FullSync || diskful[2].NodeID != 2 {
		t.Fatalf("the extra leg must full-sync on the spare node under id 2: %+v", diskful[2])
	}
}

// Restoring a replicated source into a 1-replica class ends unreplicated:
// only the seed leg survives, shed of the replication-only fields — the
// clone's embedded DRBD metadata becomes inert tail bytes.
func TestCreateVolumeRestoreShrinksToUnreplicated(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
				{Node: nodeC, NodeID: 2, Address: addrC, Diskless: true},
			},
		},
	}
	c := reshapeController(t, srcVol)

	resp, err := c.CreateVolume(t.Context(), restoreReq("1"))
	if err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.DRBD != nil || got.Spec.QuorumPolicy != "" {
		t.Fatalf("a 1-replica restore must be unreplicated: %+v", got.Spec)
	}
	if got.Spec.Source.PadForMetadata {
		t.Fatal("an unreplicated target never pads")
	}
	if len(got.Spec.Replicas) != 1 {
		t.Fatalf("want the seed leg only, got %+v", got.Spec.Replicas)
	}
	kept := got.Spec.Replicas[0]
	if kept.Node != nodeA || kept.NodeID != 0 || kept.Address != "" || kept.FullSync || kept.Diskless {
		t.Fatalf("the kept leg must shed replication fields: %+v", kept)
	}
	if len(resp.Volume.AccessibleTopology) != 1 {
		t.Fatalf("an unreplicated restore pins to its node: %+v", resp.Volume.AccessibleTopology)
	}
}

func TestCreateVolumeRestoreShrinkHonorsSelectedTopology(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	c := reshapeController(t, srcVol)
	req := restoreReq("1")
	req.AccessibilityRequirements = topologyReq(nodeB)

	resp, err := c.CreateVolume(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if len(got.Spec.Replicas) != 1 || got.Spec.Replicas[0].Node != nodeB {
		t.Fatalf("the selected node's snapshot leg must be retained: %+v", got.Spec.Replicas)
	}
	if top := resp.Volume.AccessibleTopology; len(top) != 1 || top[0].GetSegments()[constants.TopologyKey] != nodeB {
		t.Fatalf("the restored PV must stay accessible on the selected node: %+v", top)
	}
}

func TestCreateVolumeRestoreShrinkRefusesSelectedIncompleteLeg(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	c := reshapeController(t, srcVol)
	snap := &miroirv1alpha1.MiroirSnapshot{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: snapSnap1}, snap); err != nil {
		t.Fatal(err)
	}
	delete(snap.Status.PerNode, nodeB)
	if err := c.Client.Status().Update(t.Context(), snap); err != nil {
		t.Fatal(err)
	}
	req := restoreReq("1")
	req.AccessibilityRequirements = topologyReq(nodeB)

	_, err := c.CreateVolume(t.Context(), req)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("an incomplete selected leg must be ResourceExhausted, got %v", err)
	}
	if !strings.Contains(err.Error(), nodeB) {
		t.Fatalf("the refusal must name the selected node: %v", err)
	}
}

// A WaitForFirstConsumer selection with no complete snapshot leg (a
// tie-breaker's node, or one outside the replica set) is a scheduling
// artifact: the scheduler cannot see leg placement, so a refusal makes it
// re-select the same node forever and the PVC strands in
// ProvisioningFailed (#406). The shrink must relocate to the seed leg and
// let the response topology re-place the consumer.
func TestCreateVolumeRestoreShrinkRelocatesOffLeglessSelection(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
				{Node: nodeC, NodeID: 2, Address: addrC, Diskless: true},
			},
		},
	}
	c := reshapeController(t, srcVol)
	req := restoreReq("1")
	// The non-strict WFFC shape: requisite is the whole cluster, preferred
	// is rotated so the selected (legless) node leads.
	req.AccessibilityRequirements = &csi.TopologyRequirement{
		Requisite: []*csi.Topology{
			{Segments: map[string]string{constants.TopologyKey: nodeA}},
			{Segments: map[string]string{constants.TopologyKey: nodeB}},
			{Segments: map[string]string{constants.TopologyKey: nodeC}},
		},
		Preferred: []*csi.Topology{
			{Segments: map[string]string{constants.TopologyKey: nodeC}},
			{Segments: map[string]string{constants.TopologyKey: nodeA}},
			{Segments: map[string]string{constants.TopologyKey: nodeB}},
		},
	}

	resp, err := c.CreateVolume(t.Context(), req)
	if err != nil {
		t.Fatalf("a legless selection must relocate, not refuse: %v", err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if len(got.Spec.Replicas) != 1 || got.Spec.Replicas[0].Node != nodeA {
		t.Fatalf("the relocated shrink must keep the seed leg: %+v", got.Spec.Replicas)
	}
	if top := resp.Volume.AccessibleTopology; len(top) != 1 || top[0].GetSegments()[constants.TopologyKey] != nodeA {
		t.Fatalf("the restored PV must re-place the consumer on the kept leg: %+v", top)
	}
}

// Requisite stays a hard bound during relocation: when allowedTopologies
// excludes the seed's node, the shrink must keep a complete leg inside
// requisite instead of the seed.
func TestCreateVolumeRestoreShrinkRelocationHonorsRequisite(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	c := reshapeController(t, srcVol)
	req := restoreReq("1")
	req.AccessibilityRequirements = &csi.TopologyRequirement{
		Requisite: []*csi.Topology{
			{Segments: map[string]string{constants.TopologyKey: nodeB}},
			{Segments: map[string]string{constants.TopologyKey: nodeC}},
		},
		Preferred: []*csi.Topology{
			{Segments: map[string]string{constants.TopologyKey: nodeC}},
			{Segments: map[string]string{constants.TopologyKey: nodeB}},
		},
	}

	resp, err := c.CreateVolume(t.Context(), req)
	if err != nil {
		t.Fatalf("a complete leg inside requisite must satisfy the relocation: %v", err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if len(got.Spec.Replicas) != 1 || got.Spec.Replicas[0].Node != nodeB {
		t.Fatalf("the kept leg must lie within requisite, not on the excluded seed: %+v", got.Spec.Replicas)
	}
	if top := resp.Volume.AccessibleTopology; len(top) != 1 || top[0].GetSegments()[constants.TopologyKey] != nodeB {
		t.Fatalf("the restored PV must pin to the requisite leg: %+v", top)
	}
}

// Shrinking keeps Done legs over post-snapshot FullSync ones — dropping
// a free CoW clone while keeping a leg that must full-resync would be
// pure waste — and the re-derived tie-breaker takes the smallest unused
// id, not a positional one that would collide with the sparse kept set.
func TestCreateVolumeRestoreShrinkPrefersDoneLegs(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
				{Node: nodeC, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 2, Address: addrC},
			},
		},
	}
	c := reshapeController(t, srcVol)
	// node-b was added after the snapshot: no local snapshot state there.
	srcSnap := &miroirv1alpha1.MiroirSnapshot{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: snapSnap1}, srcSnap); err != nil {
		t.Fatal(err)
	}
	delete(srcSnap.Status.PerNode, nodeB)
	if err := c.Client.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}

	if _, err := c.CreateVolume(t.Context(), restoreReq("2")); err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	diskful := got.Spec.DiskfulReplicas()
	if len(diskful) != 2 || diskful[0].Node != nodeA || diskful[1].Node != nodeC {
		t.Fatalf("want the Done legs (a, c) kept, got %+v", diskful)
	}
	if diskful[0].FullSync || diskful[1].FullSync {
		t.Fatalf("kept Done legs must clone, not full-sync: %+v", diskful)
	}
	if diskful[0].NodeID != 0 || diskful[1].NodeID != 2 {
		t.Fatalf("kept legs must keep their metadata-keyed ids: %+v", diskful)
	}
	if len(got.Spec.Replicas) != 3 {
		t.Fatalf("want a re-derived tie-breaker, got %+v", got.Spec.Replicas)
	}
	if tb := got.Spec.Replicas[2]; !tb.Diskless || tb.Node != nodeB || tb.NodeID != 1 {
		t.Fatalf("tie-breaker must take the spare node under the smallest unused id: %+v", tb)
	}
}

// PadForMetadata is sticky through replicated restore chains: a padded
// source's clone is physically padded and its filesystem sized past the
// bare spec, so its joiners must pad too.
func TestCreateVolumeRestoreInheritsPadding(t *testing.T) {
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Source:       &miroirv1alpha1.VolumeSource{SnapshotName: "older-snap", PadForMetadata: true},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	c := reshapeController(t, srcVol)

	if _, err := c.CreateVolume(t.Context(), restoreReq("2")); err != nil {
		t.Fatal(err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, got); err != nil {
		t.Fatal(err)
	}
	if !got.Spec.Source.PadForMetadata {
		t.Fatal("a replicated restore of a padded source must stay padded")
	}
}

// A lagging informer after AlreadyExists must surface as Unavailable
// (retryable) — not Internal, which the provisioner treats as final and
// would record "volume not created" for a volume that exists.
func TestCreateVolumeAlreadyExistsCacheLagIsUnavailable(t *testing.T) {
	s := newScheme(t)
	// APIReader has the volume; the cached Client (interceptor) 404s it,
	// simulating an informer that has not caught up.
	existing := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	apiReader := fake.NewClientBuilder().WithScheme(s).WithObjects(existing).Build()
	cached := fake.NewClientBuilder().WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
				return apierrors.NewAlreadyExists(
					miroirv1alpha1.GroupVersion.WithResource("miroirvolumes").GroupResource(), volPvc1)
			},
		}).Build()
	c := &Controller{Client: cached, APIReader: apiReader, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	// Same shape as the existing volume, so handleCreateErr reaches the Get.
	err := c.handleCreateErr(t.Context(),
		apierrors.NewAlreadyExists(miroirv1alpha1.GroupVersion.WithResource("miroirvolumes").GroupResource(), volPvc1),
		&miroirv1alpha1.MiroirVolume{ObjectMeta: metav1.ObjectMeta{Name: volPvc1}},
		5<<30, 1, miroirv1alpha1.QuorumLastManStanding, "", poolDefault)
	if err != nil {
		t.Fatalf("APIReader has the volume; compatible retry must succeed: %v", err)
	}
}

// markVolumeFormatted runs right after Create, when the informer cache
// reliably lags the just-created object: it must read through APIReader,
// or every fresh clone fails CreateVolume into a retry loop.
func TestMarkVolumeFormattedReadsThroughAPIReader(t *testing.T) {
	s := newScheme(t)
	existing := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	// One store: reads through the cached client 404 (informer lag), while
	// APIReader and the write path see the real object.
	real := fake.NewClientBuilder().WithScheme(s).WithObjects(existing).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build()
	cached := interceptor.NewClient(real, interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return apierrors.NewNotFound(
				miroirv1alpha1.GroupVersion.WithResource("miroirvolumes").GroupResource(), volPvc1)
		},
	})
	c := &Controller{Client: cached, APIReader: real, Nodes: testNodes}

	if err := c.markVolumeFormatted(t.Context(), volPvc1); err != nil {
		t.Fatalf("APIReader has the volume; formatted flag must be recorded: %v", err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := real.Get(t.Context(), types.NamespacedName{Name: volPvc1}, got); err != nil {
		t.Fatal(err)
	}
	if !got.Status.Formatted {
		t.Fatal("formatted flag must be recorded on the volume")
	}
}

func TestPickNodeNoStorageNodes(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: fake.NewClientBuilder().WithScheme(s).Build(), Nodes: nodemap.Map{}}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected RESOURCE_EXHAUSTED, got %v", err)
	}
}

// Nodes excluded by an address conflict still carry the pool; the refusal
// must name the conflict instead of blaming pool declarations the operator
// would find correct.
func TestCreateVolumeRefusalNamesAddressConflict(t *testing.T) {
	s := newScheme(t)
	conflicted := func(pool nodemap.Pool) nodemap.Node {
		n := storageNode(pool)
		n.Address, n.AddressConflict = "10.0.100.9", true
		return n
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build(),
		Nodes: nodemap.Map{
			nodeA: conflicted(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
			nodeB: conflicted(nodemap.Pool{Backend: miroirv1alpha1.BackendLVMThin}),
		},
	}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected RESOURCE_EXHAUSTED, got %v", err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "address conflict") ||
		!strings.Contains(msg, "2 carrying it are excluded") {
		t.Fatalf("the refusal must name the address-conflict exclusion, got %q", msg)
	}
}

func TestCreateVolumeFromSnapshotEchoesContentSource(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{nodeA: miroirv1alpha1.SnapshotDone}},
	}
	cl := readyOnGet(s)
	if err := cl.Create(t.Context(), srcVol); err != nil {
		t.Fatal(err)
	}
	if err := cl.Create(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	// The status subresource strips status on create.
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Volume.ContentSource == nil {
		t.Fatal("ContentSource must be set on snapshot-restore responses")
	}
	if got := resp.Volume.ContentSource.GetSnapshot().GetSnapshotId(); got != snapSnap1 {
		t.Fatalf("ContentSource.Snapshot.SnapshotId = %q, want snap-1", got)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.Source == nil || vol.Spec.Source.SnapshotName != snapSnap1 {
		t.Fatalf("new volume must record source snapshot, got %+v", vol.Spec.Source)
	}
	if len(vol.Spec.Replicas) != 1 || vol.Spec.Replicas[0].Node != nodeA {
		t.Fatalf("placement must follow source volume, got %+v", vol.Spec.Replicas)
	}
}

// A restore of a formatted source must inherit Formatted before any pod
// stages it — a blank clone is then refused instead of mkfs'd.
func TestCreateVolumeFromSnapshotInheritsFormatted(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	srcSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{
			ReadyToUse: true, SizeBytes: 5 << 30, SourceFormatted: true,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{nodeA: miroirv1alpha1.SnapshotDone},
		},
	}
	cl := readyOnGet(s)
	if err := cl.Create(t.Context(), srcVol); err != nil {
		t.Fatal(err)
	}
	if err := cl.Create(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	// The status subresource strips status on create.
	if err := cl.Status().Update(t.Context(), srcSnap); err != nil {
		t.Fatal(err)
	}
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapSnap1},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volNew}, vol); err != nil {
		t.Fatal(err)
	}
	if !vol.Status.Formatted {
		t.Fatal("restored volume must inherit Formatted from the snapshot source")
	}
}

func TestCreateVolumeRejectsFourReplicas(t *testing.T) {
	// Exceeding --max-peers headroom; fail loudly.
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}
	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "4"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("replicas=4 must be rejected, got %v", err)
	}
}

// ALREADY_EXISTS spec check: a re-issued CreateVolume with a different
// source snapshot must reject, not silently re-point the existing CR.
func TestCreateVolumeIdempotentRejectsSourceChange(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin}},
		},
	}
	cl := readyOnGet(s)
	if err := cl.Create(t.Context(), srcVol); err != nil {
		t.Fatal(err)
	}
	snap1 := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{nodeA: miroirv1alpha1.SnapshotDone}},
	}
	snap2 := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-2"},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status: miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30,
			PerNode: map[string]miroirv1alpha1.SnapshotNodeState{nodeA: miroirv1alpha1.SnapshotDone}},
	}
	if err := cl.Create(t.Context(), snap1); err != nil {
		t.Fatal(err)
	}
	if err := cl.Status().Update(t.Context(), snap1); err != nil {
		t.Fatal(err)
	}
	if err := cl.Create(t.Context(), snap2); err != nil {
		t.Fatal(err)
	}
	if err := cl.Status().Update(t.Context(), snap2); err != nil {
		t.Fatal(err)
	}
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}
	mk := func(snapID string) *csi.CreateVolumeRequest {
		return &csi.CreateVolumeRequest{
			Name:               "pvc-r",
			VolumeCapabilities: volCaps(),
			CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
			VolumeContentSource: &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapID},
				},
			},
		}
	}
	if _, err := c.CreateVolume(t.Context(), mk(snapSnap1)); err != nil {
		t.Fatal(err)
	}
	// Same name, different source snapshot → ALREADY_EXISTS, not silent
	// re-pointing of the existing CR's source field.
	_, err := c.CreateVolume(t.Context(), mk("snap-2"))
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("source change must be ALREADY_EXISTS, got %v", err)
	}
}

// allowRemoteVolumeAccess=true drops the PV's accessible topology (pods
// schedule anywhere; non-replica nodes attach a diskless client leg) and
// records the opt-in on the volume spec.
func TestCreateVolumeRemoteAccessDropsTopology(t *testing.T) {
	s := newScheme(t)
	c := &Controller{
		Client:           readyOnGet(s, nodeObj(nodeA, addrA), nodeObj(nodeB, addrB)),
		Nodes:            testNodes,
		ProvisionTimeout: 2 * time.Second,
	}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-remote",
		VolumeCapabilities: volCaps(),
		Parameters: map[string]string{
			constants.ParamReplicas:          "2",
			constants.ParamAllowRemoteAccess: paramTrue,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Volume.AccessibleTopology) != 0 {
		t.Fatalf("remote-access volume must carry no topology: %+v", resp.Volume.AccessibleTopology)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-remote"}, vol); err != nil {
		t.Fatal(err)
	}
	if !vol.Spec.AllowRemoteAccess {
		t.Fatal("spec.allowRemoteAccess not recorded")
	}
}

func TestParseBitmapGranularity(t *testing.T) {
	cases := map[string]struct {
		raw      string
		replicas int
		want     int64
		wantErr  bool
	}{
		"absent means default":      {raw: "", replicas: 2, want: 0},
		"absent ok on unreplicated": {raw: "", replicas: 1, want: 0},
		"valid 64k":                 {raw: "65536", replicas: 2, want: 65536},
		"floor 4k":                  {raw: "4096", replicas: 2, want: 4096},
		"ceiling 1M":                {raw: "1048576", replicas: 2, want: 1048576},
		"rejected below 4k":         {raw: "2048", replicas: 2, wantErr: true},
		"rejected above 1M":         {raw: "2097152", replicas: 2, wantErr: true},
		"rejected non power of two": {raw: "65537", replicas: 2, wantErr: true},
		"rejected non-numeric":      {raw: "64k", replicas: 2, wantErr: true},
		"rejected on unreplicated":  {raw: "65536", replicas: 1, wantErr: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			params := map[string]string{}
			if tc.raw != "" {
				params[constants.ParamBitmapGranularity] = tc.raw
			}
			got, err := parseBitmapGranularity(params, tc.replicas)
			if tc.wantErr {
				if status.Code(err) != codes.InvalidArgument {
					t.Fatalf("want InvalidArgument, got %v", err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("parseBitmapGranularity = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestParseAllowRemoteAccess(t *testing.T) {
	cases := map[string]struct {
		raw      string
		replicas int
		want     bool
		wantErr  bool
	}{
		"absent defaults on (replicated)":    {raw: "", replicas: 2, want: true},
		"absent defaults off (unreplicated)": {raw: "", replicas: 1, want: false},
		"explicit false":                     {raw: paramFalse, replicas: 2, want: false},
		"enabled on replicated":              {raw: paramTrue, replicas: 2, want: true},
		"rejected on unreplicated":           {raw: paramTrue, replicas: 1, wantErr: true},
		"rejected on invalid value":          {raw: "yes", replicas: 2, wantErr: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			params := map[string]string{}
			if tc.raw != "" {
				params[constants.ParamAllowRemoteAccess] = tc.raw
			}
			got, err := parseAllowRemoteAccess(params, tc.replicas)
			if tc.wantErr {
				if status.Code(err) != codes.InvalidArgument {
					t.Fatalf("want InvalidArgument, got %v", err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("parseAllowRemoteAccess = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

// Expansion must honor the same capacity guardrails as CreateVolume: one
// PVC grown past the pool ENOSPCs every thin volume sharing it.
func TestControllerExpandRefusesBeyondHeadroom(t *testing.T) {
	s := newScheme(t)
	v := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 10 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
			},
		},
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).
			WithObjects(v, miroirNodeObj(nodeA, 100*gib, 95*gib)).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build(),
		ProvisionTimeout: time.Second,
	}

	_, err := c.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      volPvc1,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 10 << 40}, // 10 TiB
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("a grow past the pool guardrails must refuse, got %v", err)
	}
	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: volPvc1}, got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.SizeBytes != 10<<30 {
		t.Fatalf("a refused grow must not touch the spec: %d", got.Spec.SizeBytes)
	}
}

// A node without fresh stats admits the grow, matching place().
func TestControllerExpandAdmitsWithoutStats(t *testing.T) {
	s := newScheme(t)
	v := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 10 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
			},
		},
		Status: miroirv1alpha1.MiroirVolumeStatus{
			PerNode: map[string]miroirv1alpha1.ReplicaStatus{
				nodeA: {SizeBytes: 20 << 30}, // realization already caught up
			},
		},
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(v).
			WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).Build(),
		ProvisionTimeout: time.Second,
	}

	if _, err := c.ControllerExpandVolume(t.Context(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      volPvc1,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 20 << 30},
	}); err != nil {
		t.Fatalf("no fresh stats must admit: %v", err)
	}
}

// A Volume-type content source (PVC clone) is not implemented; silently
// ignoring it would provision a blank volume under a clone's name.
// CreateSnapshot idempotency: a same-name retry with the same source
// returns the existing snapshot; the same name for a different source is
// AlreadyExists.
func TestCreateSnapshotIdempotent(t *testing.T) {
	s := newScheme(t)
	v := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volPvc1},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 10 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeA, Backend: miroirv1alpha1.BackendZFS}},
		},
	}
	other := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-2"},
		Spec:       miroirv1alpha1.MiroirVolumeSpec{SizeBytes: 1 << 30},
	}
	c := &Controller{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(v, other).
			WithStatusSubresource(&miroirv1alpha1.MiroirSnapshot{}).Build(),
	}

	first, err := c.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{
		Name: snapSnap1, SourceVolumeId: volPvc1,
	})
	if err != nil {
		t.Fatal(err)
	}
	retry, err := c.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{
		Name: snapSnap1, SourceVolumeId: volPvc1,
	})
	if err != nil {
		t.Fatalf("same-name same-source retry must succeed: %v", err)
	}
	if retry.Snapshot.SnapshotId != first.Snapshot.SnapshotId {
		t.Fatalf("retry must return the existing snapshot: %+v", retry.Snapshot)
	}

	_, err = c.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{
		Name: snapSnap1, SourceVolumeId: "pvc-2",
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("same name for a different source must be AlreadyExists, got %v", err)
	}
}

// Tokens are positional: pages must neither skip nor duplicate, and a
// garbage or out-of-range token is Aborted per the CSI spec.
func TestListVolumesPagination(t *testing.T) {
	s := newScheme(t)
	objs := make([]client.Object, 0, 3)
	for _, name := range []string{"pvc-b", "pvc-a", "pvc-c"} {
		objs = append(objs, &miroirv1alpha1.MiroirVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       miroirv1alpha1.MiroirVolumeSpec{SizeBytes: 1 << 30},
		})
	}
	c := &Controller{Client: fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()}

	page1, err := c.ListVolumes(t.Context(), &csi.ListVolumesRequest{MaxEntries: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page1.Entries) != 2 || page1.Entries[0].Volume.VolumeId != "pvc-a" ||
		page1.Entries[1].Volume.VolumeId != "pvc-b" {
		t.Fatalf("page 1 must be the first two in stable order: %+v", page1.Entries)
	}
	if page1.NextToken == "" {
		t.Fatal("a truncated page must return a token")
	}

	page2, err := c.ListVolumes(t.Context(), &csi.ListVolumesRequest{
		MaxEntries: 2, StartingToken: page1.NextToken,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(page2.Entries) != 1 || page2.Entries[0].Volume.VolumeId != "pvc-c" ||
		page2.NextToken != "" {
		t.Fatalf("page 2 must hold the remainder with no token: %+v", page2)
	}

	for _, token := range []string{"9", "x", "-1"} {
		if _, err := c.ListVolumes(t.Context(), &csi.ListVolumesRequest{StartingToken: token}); status.Code(err) != codes.Aborted {
			t.Fatalf("token %q must be Aborted, got %v", token, err)
		}
	}
}

// CreateVolume stamps the PVC-ref labels from the provisioner's
// --extra-create-metadata parameters; without them the CR stays unlabeled
// (the membership reconciler backfills from the PV instead).
func TestCreateVolumeStampsPVCRefLabels(t *testing.T) {
	s := newScheme(t)
	c := &Controller{
		Client:           readyOnGet(s, nodeObj(nodeA, addrA), nodeObj(nodeB, "192.168.1.42")),
		Nodes:            testNodes,
		ProvisionTimeout: 2 * time.Second,
	}

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-labeled",
		VolumeCapabilities: volCaps(),
		Parameters: map[string]string{
			constants.ParamReplicas: "2",
			paramPVCName:            "config-jellyfin",
			paramPVCNamespace:       "media",
		},
	}); err != nil {
		t.Fatal(err)
	}
	vol := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-labeled"}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Labels[constants.LabelPVCName] != "config-jellyfin" ||
		vol.Labels[constants.LabelPVCNamespace] != "media" {
		t.Fatalf("PVC-ref labels not stamped: %v", vol.Labels)
	}

	if _, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               "pvc-unlabeled",
		VolumeCapabilities: volCaps(),
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-unlabeled"}, vol); err != nil {
		t.Fatal(err)
	}
	if len(vol.Labels) != 0 {
		t.Fatalf("volume without PVC metadata must stay unlabeled: %v", vol.Labels)
	}
}

// cloneReadyClient simulates the agents for the clone path: volumes flip
// Ready and snapshots flip ReadyToUse (every diskful leg Done, size and
// formatted flag captured from the source volume) on Get.
func cloneReadyClient(s *runtime.Scheme, objs ...client.Object) client.WithWatch {
	return fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}, &miroirv1alpha1.MiroirSnapshot{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				switch o := obj.(type) {
				case *miroirv1alpha1.MiroirVolume:
					o.Status.Phase = miroirv1alpha1.VolumeReady
				case *miroirv1alpha1.MiroirSnapshot:
					vol := &miroirv1alpha1.MiroirVolume{}
					if err := c.Get(ctx, client.ObjectKey{Name: o.Spec.VolumeName}, vol); err != nil {
						return nil //nolint:nilerr // volume gone: leave the snapshot untouched
					}
					o.Status.ReadyToUse = true
					o.Status.SizeBytes = vol.Spec.SizeBytes
					o.Status.SourceFormatted = vol.Status.Formatted
					if o.Status.PerNode == nil {
						o.Status.PerNode = map[string]miroirv1alpha1.SnapshotNodeState{}
					}
					for _, rep := range vol.Spec.DiskfulReplicas() {
						o.Status.PerNode[rep.Node] = miroirv1alpha1.SnapshotDone
					}
				}
				return nil
			},
		}).
		Build()
}

// A volume content source rides the snapshot-restore path through an
// internal clone-source snapshot: deterministic name, owner reference to
// the source volume, and a response echoing the volume source.
func TestCreateVolumeCloneCutsInternalSnapshot(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes:    5 << 30,
			QuorumPolicy: miroirv1alpha1.QuorumFreeze,
			DRBD:         &miroirv1alpha1.DRBDSpec{Port: 7000},
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin, NodeID: 0, Address: staleAddrA},
				{Node: nodeB, Backend: miroirv1alpha1.BackendZFS, NodeID: 1, Address: staleAddrB},
			},
		},
	}
	cl := cloneReadyClient(s, srcVol, nodeObj(nodeA, addrA), nodeObj(nodeB, addrB))
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	resp, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		Parameters:         map[string]string{constants.ParamReplicas: "2"},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: volSrc},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Volume.ContentSource.GetVolume().GetVolumeId(); got != volSrc {
		t.Fatalf("response must echo the volume content source, got %+v", resp.Volume.ContentSource)
	}

	snapName := constants.CloneSnapshotPrefix + volNew
	snap := &miroirv1alpha1.MiroirSnapshot{}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: snapName}, snap); err != nil {
		t.Fatal(err)
	}
	if snap.Spec.VolumeName != volSrc {
		t.Fatalf("internal snapshot must capture the source volume, got %q", snap.Spec.VolumeName)
	}
	if len(snap.OwnerReferences) != 1 || snap.OwnerReferences[0].Name != volSrc ||
		snap.OwnerReferences[0].Kind != volumeKind {
		t.Fatalf("internal snapshot must be owned by the source volume: %+v", snap.OwnerReferences)
	}

	vol := &miroirv1alpha1.MiroirVolume{}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: volNew}, vol); err != nil {
		t.Fatal(err)
	}
	if vol.Spec.Source == nil || vol.Spec.Source.SnapshotName != snapName {
		t.Fatalf("clone must restore from the internal snapshot: %+v", vol.Spec.Source)
	}
	nodes := map[string]bool{}
	for _, rep := range vol.Spec.Replicas {
		nodes[rep.Node] = true
		if rep.FullSync {
			t.Fatalf("clone legs restore from local snapshots, not FullSync: %+v", rep)
		}
	}
	if !nodes[nodeA] || !nodes[nodeB] {
		t.Fatalf("clone placement must follow the source, got %+v", vol.Spec.Replicas)
	}
}

func TestCreateVolumeCloneIdempotent(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeB, Backend: miroirv1alpha1.BackendZFS}},
		},
	}
	c := &Controller{Client: cloneReadyClient(s, srcVol), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}
	req := &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: volSrc},
			},
		},
	}

	if _, err := c.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateVolume(t.Context(), req); err != nil {
		t.Fatalf("identical clone retry must succeed: %v", err)
	}
}

// The clone shape checks run before anything is cut: a class that can
// never match the source must not leave an internal snapshot behind.
func TestCreateVolumeCloneShapeChecksRunBeforeCut(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeB, Backend: miroirv1alpha1.BackendZFS}},
		},
	}

	cases := []struct {
		name   string
		source string
		size   int64
		params map[string]string
		want   codes.Code
	}{
		{name: "smaller than source", source: volSrc, size: 1 << 30, want: codes.InvalidArgument},
		{name: "cross pool", source: volSrc, size: 5 << 30,
			params: map[string]string{constants.ParamPool: poolFast}, want: codes.InvalidArgument},
		{name: "missing source volume", source: "pvc-missing", size: 5 << 30, want: codes.NotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl := cloneReadyClient(s, srcVol.DeepCopy())
			c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}
			_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
				Name:               volNew,
				VolumeCapabilities: volCaps(),
				CapacityRange:      &csi.CapacityRange{RequiredBytes: tc.size},
				Parameters:         tc.params,
				VolumeContentSource: &csi.VolumeContentSource{
					Type: &csi.VolumeContentSource_Volume{
						Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: tc.source},
					},
				},
			})
			if status.Code(err) != tc.want {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
			snaps := &miroirv1alpha1.MiroirSnapshotList{}
			if err := cl.List(t.Context(), snaps); err != nil {
				t.Fatal(err)
			}
			if len(snaps.Items) != 0 {
				t.Fatalf("a refused clone must not cut a snapshot: %+v", snaps.Items)
			}
		})
	}
}

func TestCreateVolumeRejectsEmptyVolumeSourceID(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: readyOnGet(s), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volPvc1,
		VolumeCapabilities: volCaps(),
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("an empty volume source id must be InvalidArgument, got %v", err)
	}
}

// DeleteVolume of a clone also deletes its internal source snapshot; a
// non-clone volume's delete leaves user snapshots alone.
func TestDeleteVolumeCleansCloneSourceSnapshot(t *testing.T) {
	s := newScheme(t)
	vol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volNew},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Source:    &miroirv1alpha1.VolumeSource{SnapshotName: constants.CloneSnapshotPrefix + volNew},
		},
	}
	cloneSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:            constants.CloneSnapshotPrefix + volNew,
			OwnerReferences: []metav1.OwnerReference{volumeOwnerRef(volSrc)},
		},
		Spec: miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
	}
	userSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volNew},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(vol, cloneSnap, userSnap).Build()
	c := &Controller{Client: cl}

	if _, err := c.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: volNew}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: cloneSnap.Name}, &miroirv1alpha1.MiroirSnapshot{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the internal clone-source snapshot must die with the clone: %v", err)
	}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: snapSnap1}, &miroirv1alpha1.MiroirSnapshot{}); err != nil {
		t.Fatalf("user snapshots must survive the volume delete: %v", err)
	}
}

func TestCreateSnapshotRejectsReservedPrefix(t *testing.T) {
	s := newScheme(t)
	c := &Controller{Client: fake.NewClientBuilder().WithScheme(s).Build()}

	_, err := c.CreateSnapshot(t.Context(), &csi.CreateSnapshotRequest{
		Name: constants.CloneSnapshotPrefix + "x", SourceVolumeId: volPvc1,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("the clone- prefix is reserved, got %v", err)
	}
}

func TestListSnapshotsHidesCloneSourceSnapshots(t *testing.T) {
	s := newScheme(t)
	userSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapSnap1},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
	}
	cloneSnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:            constants.CloneSnapshotPrefix + volNew,
			OwnerReferences: []metav1.OwnerReference{volumeOwnerRef(volSrc)},
		},
		Spec: miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
	}
	// Named like an internal snapshot but created before the prefix
	// reservation: no owner reference, so it is the user's.
	legacySnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: constants.CloneSnapshotPrefix + "legacy"},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
	}
	c := &Controller{Client: fake.NewClientBuilder().WithScheme(s).WithObjects(userSnap, cloneSnap, legacySnap).Build()}

	resp, err := c.ListSnapshots(t.Context(), &csi.ListSnapshotsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, e := range resp.Entries {
		listed[e.Snapshot.SnapshotId] = true
	}
	if len(listed) != 2 || !listed[snapSnap1] || !listed[legacySnap.Name] {
		t.Fatalf("only the owned internal snapshot must stay hidden: %+v", resp.Entries)
	}
}

// A clone whose volume name is already taken by something that is not
// this clone can only end in AlreadyExists — it must be refused before
// the cut, or the doomed request freezes the source for a snapshot
// round and leaks its result.
func TestCreateVolumeCloneNameCollisionCutsNothing(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeB, Backend: miroirv1alpha1.BackendZFS}},
		},
	}
	taken := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volNew},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeB, Backend: miroirv1alpha1.BackendZFS}},
		},
	}
	cl := cloneReadyClient(s, srcVol, taken)
	c := &Controller{Client: cl, Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: volSrc},
			},
		},
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("a taken non-clone name must be AlreadyExists, got %v", err)
	}
	snaps := &miroirv1alpha1.MiroirSnapshotList{}
	if err := cl.List(t.Context(), snaps); err != nil {
		t.Fatal(err)
	}
	if len(snaps.Items) != 0 {
		t.Fatalf("the refused clone must not cut a snapshot: %+v", snaps.Items)
	}
}

// volumeOwnerRef is the marker an internal clone-source snapshot wears:
// the owner reference ensureSnapshot stamps for garbage collection.
func volumeOwnerRef(volume string) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: miroirv1alpha1.GroupVersion.String(),
		Kind:       volumeKind,
		Name:       volume,
		UID:        "uid-" + types.UID(volume),
	}
}

// A user snapshot that merely wears the clone- prefix (created before
// the reservation) must survive the deletion of a volume whose derived
// internal name collides with it.
func TestDeleteVolumeSparesLegacyPrefixedSnapshot(t *testing.T) {
	s := newScheme(t)
	vol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volNew},
		Spec:       miroirv1alpha1.MiroirVolumeSpec{SizeBytes: 5 << 30},
	}
	legacySnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: constants.CloneSnapshotPrefix + volNew},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(vol, legacySnap).Build()
	c := &Controller{Client: cl}

	if _, err := c.DeleteVolume(t.Context(), &csi.DeleteVolumeRequest{VolumeId: volNew}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), types.NamespacedName{Name: legacySnap.Name}, &miroirv1alpha1.MiroirSnapshot{}); err != nil {
		t.Fatalf("a legacy user snapshot wearing the prefix must survive: %v", err)
	}
}

// A clone must never adopt a pre-reservation user snapshot occupying its
// reserved name: it would clone whatever that snapshot captured back
// then instead of cutting fresh source data.
func TestCreateVolumeCloneRefusesLegacyPrefixedSnapshot(t *testing.T) {
	s := newScheme(t)
	srcVol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: volSrc},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas:  []miroirv1alpha1.Replica{{Node: nodeB, Backend: miroirv1alpha1.BackendZFS}},
		},
	}
	legacySnap := &miroirv1alpha1.MiroirSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: constants.CloneSnapshotPrefix + volNew},
		Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: volSrc},
		Status:     miroirv1alpha1.MiroirSnapshotStatus{ReadyToUse: true, SizeBytes: 5 << 30},
	}
	c := &Controller{Client: cloneReadyClient(s, srcVol, legacySnap), Nodes: testNodes, ProvisionTimeout: 2 * time.Second}

	_, err := c.CreateVolume(t.Context(), &csi.CreateVolumeRequest{
		Name:               volNew,
		VolumeCapabilities: volCaps(),
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 << 30},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: volSrc},
			},
		},
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("a legacy snapshot on the reserved name must refuse the clone, got %v", err)
	}
}

// --- Phase 3: Node unreachability surfacing in waitReady ---

// frozenClient returns a client that stores objects but never flips them to
// Ready/Degraded on Get — waitReady will always time out against it.
func frozenClient(s *runtime.Scheme, objs ...client.Object) client.WithWatch {
	return fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}, &miroirv1alpha1.MiroirSnapshot{}).
		Build()
}

// testRecorder is a simple in-memory EventRecorder for tests.
type testRecorder struct {
	events []recordedEvent
}

type recordedEvent struct {
	regarding runtime.Object
	eventType string
	reason    string
	action    string
	note      string
}

func (r *testRecorder) Eventf(regarding, _ runtime.Object, eventType, reason, action, noteFmt string, args ...any) {
	r.events = append(r.events, recordedEvent{
		regarding: regarding,
		eventType: eventType,
		reason:    reason,
		action:    action,
		note:      fmt.Sprintf(noteFmt, args...),
	})
}

func (r *testRecorder) hasNodeUnreachableEvent() bool {
	for _, e := range r.events {
		if e.reason == "NodeUnreachable" {
			return true
		}
	}
	return false
}

// probeTime stamps a metav1.Time at the given offset from now.
func probeTime(offset time.Duration) *metav1.Time {
	t := metav1.NewTime(time.Now().Add(offset))
	return &t
}

// volumeWithStatus creates a minimal volume stuck in Creating for timeout
// tests (2 diskful replicas, node-a lvmthin, node-b zfs).
func volumeWithStatus(name string, perNode map[string]miroirv1alpha1.ReplicaStatus) *miroirv1alpha1.MiroirVolume {
	return &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
				{Node: nodeB, Backend: miroirv1alpha1.BackendZFS},
			},
		},
		Status: miroirv1alpha1.MiroirVolumeStatus{
			Phase:   miroirv1alpha1.VolumeCreating,
			PerNode: perNode,
		},
	}
}

// TestWaitReadyNodeUnreachableAbsentPerNode: waitReady times out, one
// expected node has no PerNode entry → FailedPrecondition, NodeUnreachable
// condition set, event emitted.
func TestWaitReadyNodeUnreachableAbsentPerNode(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	// node-b has no PerNode entry — the agent never reported.
	vol := volumeWithStatus("pvc-absent", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	c := &Controller{
		Client:           frozenClient(s, vol),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-absent")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("absent PerNode must be FailedPrecondition, got %v", err)
	}
	if !strings.Contains(err.Error(), nodeB) {
		t.Fatalf("error must name the unreachable node %s: %v", nodeB, err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-absent"}, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("NodeUnreachable condition must be True, got %+v", cond)
	}
	if !rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must be emitted")
	}
}

// TestWaitReadyNodeUnreachableStalePerNode: waitReady times out, one
// expected node has LastProbedAt 15 minutes ago → FailedPrecondition,
// NodeUnreachable condition set.
func TestWaitReadyNodeUnreachableStalePerNode(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	vol := volumeWithStatus("pvc-stale", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
		nodeB: {SizeBytes: 5 << 30, LastProbedAt: probeTime(-15 * time.Minute)},
	})
	c := &Controller{
		Client:           frozenClient(s, vol),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-stale")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale probe must be FailedPrecondition, got %v", err)
	}
	if !strings.Contains(err.Error(), nodeB) {
		t.Fatalf("error must name %s: %v", nodeB, err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-stale"}, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("NodeUnreachable condition must be True, got %+v", cond)
	}
	if !rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must be emitted")
	}
}

func TestWaitReadyRejectsDegradedWithUnreachableReplica(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	vol := volumeWithStatus("pvc-degraded-unreachable", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	vol.Status.Phase = miroirv1alpha1.VolumeDegraded
	c := &Controller{
		Client:           frozenClient(s, vol),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), vol.Name)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Degraded with an unreachable replica must not provision, got %v", err)
	}
	if !strings.Contains(err.Error(), nodeB) {
		t.Fatalf("error must name the unreachable node %s: %v", nodeB, err)
	}
	if !rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must be emitted")
	}
}

// TestWaitReadyGenuineTimeoutAllNodesFresh: waitReady times out, all
// expected nodes have fresh PerNode but phase is Creating →
// DeadlineExceeded (not FailedPrecondition), no NodeUnreachable condition.
func TestWaitReadyGenuineTimeoutAllNodesFresh(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	vol := volumeWithStatus("pvc-genuine", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
		nodeB: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	c := &Controller{
		Client:           frozenClient(s, vol),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-genuine")
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("all nodes fresh must be DeadlineExceeded, got %v", err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-genuine"}, got); err != nil {
		t.Fatal(err)
	}
	if meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable) != nil {
		t.Fatal("NodeUnreachable condition must not be set when all nodes are fresh")
	}
	if rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must not be emitted for a genuine timeout")
	}
}

// TestWaitReadyClearsNodeUnreachableCondition: waitReady succeeds with a
// pre-existing NodeUnreachable condition → condition set to False.
func TestWaitReadyClearsNodeUnreachableCondition(t *testing.T) {
	s := newScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	vol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-clear"},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
			},
		},
		Status: miroirv1alpha1.MiroirVolumeStatus{
			Phase: miroirv1alpha1.VolumeCreating,
			PerNode: map[string]miroirv1alpha1.ReplicaStatus{
				nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
			},
			Conditions: []metav1.Condition{{
				Type:               miroirv1alpha1.ConditionNodeUnreachable,
				Status:             metav1.ConditionTrue,
				LastTransitionTime: now,
				Reason:             "AgentUnreachable",
			}},
		},
	}
	c := &Controller{
		Client:           readyOnGet(s, vol),
		ProvisionTimeout: time.Second,
	}

	if err := c.waitReady(t.Context(), "pvc-clear"); err != nil {
		t.Fatalf("waitReady must succeed: %v", err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-clear"}, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("NodeUnreachable condition must be cleared to False, got %+v", cond)
	}
}

// TestWaitReadyNoConditionOnDegraded: waitReady succeeds with
// Phase == Degraded → no NodeUnreachable condition is set (Degraded is a
// valid terminal state).
func TestWaitReadyNoConditionOnDegraded(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	vol := &miroirv1alpha1.MiroirVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-degraded"},
		Spec: miroirv1alpha1.MiroirVolumeSpec{
			SizeBytes: 5 << 30,
			Replicas: []miroirv1alpha1.Replica{
				{Node: nodeA, Backend: miroirv1alpha1.BackendLVMThin},
			},
		},
	}
	c := &Controller{
		Client:           degradedOnGet(s),
		Recorder:         rec,
		ProvisionTimeout: time.Second,
	}
	// Seed the volume before the interceptor flips it.
	if err := c.Client.Create(t.Context(), vol.DeepCopy()); err != nil {
		t.Fatal(err)
	}

	if err := c.waitReady(t.Context(), "pvc-degraded"); err != nil {
		t.Fatalf("Degraded must succeed: %v", err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-degraded"}, got); err != nil {
		t.Fatal(err)
	}
	if meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable) != nil {
		t.Fatal("NodeUnreachable condition must not be set on Degraded success")
	}
	if rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must not be emitted on Degraded success")
	}
}

// TestWaitReadyNilLastProbedAtLegacyVolume: waitReady times out with a
// legacy volume whose PerNode entry exists but LastProbedAt is nil (volume
// created before Phase 1 upgrade). The nil probe is treated as fresh, not
// stale → DeadlineExceeded returned, no NodeUnreachable condition, no
// event. Verifies backward compatibility.
func TestWaitReadyNilLastProbedAtLegacyVolume(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	// 2 diskful replicas, nodeB has PerNode but nil LastProbedAt.
	vol := volumeWithStatus("pvc-legacy", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
		nodeB: {SizeBytes: 5 << 30, LastProbedAt: nil},
	})
	c := &Controller{
		Client:           frozenClient(s, vol),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-legacy")
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("nil LastProbedAt must be DeadlineExceeded, got %v", err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-legacy"}, got); err != nil {
		t.Fatal(err)
	}
	if meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable) != nil {
		t.Fatal("NodeUnreachable condition must not be set for nil LastProbedAt")
	}
	if rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must not be emitted for nil LastProbedAt")
	}
}

// TestWaitReadyPolledNilColdCache: the informer cache has not warmed up,
// so every poll Get returns NotFound → polled stays nil → after timeout
// the fallback Get also fails → DeadlineExceeded returned, no condition
// set. This is the path where the controller can't even read the volume
// after the timeout.
func TestWaitReadyPolledNilColdCache(t *testing.T) {
	s := newScheme(t)
	// Client with no objects at all — every Get returns NotFound.
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&miroirv1alpha1.MiroirVolume{}).
		Build()
	c := &Controller{
		Client:           cl,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-ghost")
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("absent volume must be DeadlineExceeded, got %v", err)
	}
}

// TestWaitReadyNodeUnreachableRecorderNil: exercises the timeout path with
// Recorder == nil — condition must still be set, no panic must occur.
func TestWaitReadyNodeUnreachableRecorderNil(t *testing.T) {
	s := newScheme(t)
	vol := volumeWithStatus("pvc-nilrec", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	c := &Controller{
		Client:           frozenClient(s, vol),
		Recorder:         nil,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-nilrec")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("absent PerNode must be FailedPrecondition, got %v", err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-nilrec"}, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("NodeUnreachable condition must be True even with nil Recorder, got %+v", cond)
	}
}

// TestWaitReadyAbsentPerNodeFreshHeartbeat: waitReady times out with one
// node's PerNode entry absent, but that node's MiroirNode heartbeat is
// fresh — the agent is alive and merely slow to first-touch the volume.
// → DeadlineExceeded (retryable), no NodeUnreachable condition, no event.
func TestWaitReadyAbsentPerNodeFreshHeartbeat(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	vol := volumeWithStatus("pvc-slow-agent", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	mn := &miroirv1alpha1.MiroirNode{
		ObjectMeta: metav1.ObjectMeta{Name: nodeB},
		Status:     miroirv1alpha1.MiroirNodeStatus{ObservedAt: probeTime(0)},
	}
	c := &Controller{
		Client:           frozenClient(s, vol, mn),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-slow-agent")
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("absent PerNode with a fresh heartbeat must be DeadlineExceeded, got %v", err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-slow-agent"}, got); err != nil {
		t.Fatal(err)
	}
	if meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable) != nil {
		t.Fatal("NodeUnreachable condition must not be set while the agent heartbeat is fresh")
	}
	if rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must not be emitted while the agent heartbeat is fresh")
	}
}

// TestWaitReadyAbsentPerNodeStaleHeartbeat: absent PerNode entry AND a
// stale MiroirNode heartbeat — the agent is genuinely down.
// → FailedPrecondition, condition set, event emitted.
func TestWaitReadyAbsentPerNodeStaleHeartbeat(t *testing.T) {
	s := newScheme(t)
	rec := &testRecorder{}
	vol := volumeWithStatus("pvc-dead-agent", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	mn := &miroirv1alpha1.MiroirNode{
		ObjectMeta: metav1.ObjectMeta{Name: nodeB},
		Status:     miroirv1alpha1.MiroirNodeStatus{ObservedAt: probeTime(-10 * time.Minute)},
	}
	c := &Controller{
		Client:           frozenClient(s, vol, mn),
		Recorder:         rec,
		ProvisionTimeout: time.Millisecond,
	}

	err := c.waitReady(t.Context(), "pvc-dead-agent")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("absent PerNode with a stale heartbeat must be FailedPrecondition, got %v", err)
	}
	if !strings.Contains(err.Error(), nodeB) {
		t.Fatalf("error must name the unreachable node %s: %v", nodeB, err)
	}

	got := &miroirv1alpha1.MiroirVolume{}
	if err := c.Client.Get(t.Context(), types.NamespacedName{Name: "pvc-dead-agent"}, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, miroirv1alpha1.ConditionNodeUnreachable)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("NodeUnreachable condition must be True, got %+v", cond)
	}
	if !rec.hasNodeUnreachableEvent() {
		t.Fatal("NodeUnreachable event must be emitted")
	}
}

// TestWaitReadyBeatsCallerDeadline: with the RPC deadline in ctx tighter
// than ProvisionTimeout, waitReady must reserve headroom and return its
// verdict (FailedPrecondition here) before the caller's deadline — a
// verdict returned after the sidecar hung up is only ever observed as the
// sidecar's own retryable DeadlineExceeded.
func TestWaitReadyBeatsCallerDeadline(t *testing.T) {
	s := newScheme(t)
	vol := volumeWithStatus("pvc-deadline", map[string]miroirv1alpha1.ReplicaStatus{
		nodeA: {SizeBytes: 5 << 30, LastProbedAt: probeTime(0)},
	})
	c := &Controller{
		Client:           frozenClient(s, vol),
		ProvisionTimeout: time.Hour,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()

	start := time.Now()
	err := c.waitReady(ctx, "pvc-deadline")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("absent PerNode must be FailedPrecondition, got %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 6*time.Second {
		t.Fatalf("waitReady must return before the caller's deadline, took %v", elapsed)
	}
}

func TestListSnapshotsPagination(t *testing.T) {
	s := newScheme(t)
	objs := make([]client.Object, 0, 3)
	const snapA, snapB, snapC = "snap-a", "snap-b", "snap-c"
	for _, name := range []string{snapB, snapA, snapC} {
		objs = append(objs, &miroirv1alpha1.MiroirSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       miroirv1alpha1.MiroirSnapshotSpec{VolumeName: "pvc-1"},
		})
	}
	c := &Controller{Client: fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()}

	tests := []struct {
		name      string
		req       *csi.ListSnapshotsRequest
		want      []string
		wantToken string
		wantCode  codes.Code
	}{
		{name: "no limit", req: &csi.ListSnapshotsRequest{}, want: []string{snapA, snapB, snapC}},
		{name: "first page", req: &csi.ListSnapshotsRequest{MaxEntries: 2}, want: []string{snapA, snapB}, wantToken: "2"},
		{name: "last page", req: &csi.ListSnapshotsRequest{MaxEntries: 2, StartingToken: "2"}, want: []string{snapC}},
		{name: "token past the end", req: &csi.ListSnapshotsRequest{StartingToken: "9"}, wantCode: codes.Aborted},
		{name: "garbage token", req: &csi.ListSnapshotsRequest{StartingToken: "x"}, wantCode: codes.Aborted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := c.ListSnapshots(t.Context(), tt.req)
			if status.Code(err) != tt.wantCode {
				t.Fatalf("code = %v, want %v", status.Code(err), tt.wantCode)
			}
			var got []string
			for _, e := range resp.GetEntries() {
				got = append(got, e.Snapshot.SnapshotId)
			}
			if !slices.Equal(got, tt.want) || resp.GetNextToken() != tt.wantToken {
				t.Fatalf("got %v next %q, want %v next %q", got, resp.GetNextToken(), tt.want, tt.wantToken)
			}
		})
	}
}

func TestFailedDetail(t *testing.T) {
	tests := []struct {
		name    string
		perNode map[string]miroirv1alpha1.ReplicaStatus
		want    string
	}{
		{name: "no cause reported", perNode: map[string]miroirv1alpha1.ReplicaStatus{"node-a": {}}, want: "no replica reported a cause"},
		{
			name: "causes in node order",
			perNode: map[string]miroirv1alpha1.ReplicaStatus{
				"node-b": {Message: "pool full"}, "node-a": {Message: "no such pool"}, "node-c": {},
			},
			want: "node-a: no such pool; node-b: pool full",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vol := &miroirv1alpha1.MiroirVolume{Status: miroirv1alpha1.MiroirVolumeStatus{PerNode: tt.perNode}}
			if got := failedDetail(vol); got != tt.want {
				t.Fatalf("failedDetail() = %q, want %q", got, tt.want)
			}
		})
	}
}
