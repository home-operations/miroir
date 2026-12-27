//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	miroirv1alpha1 "github.com/home-operations/miroir/api/v1alpha1"
)

// Real DRBD is the point here: that adjust changes the secret of a live
// connection without dropping it, and that the next handshake succeeds with
// the new one.
var _ = Describe("DRBD peer secret", Ordered, func() {
	const (
		ns          = "miroir-e2e-peersecret"
		plainSecret = "0123456789abcdef0123456789abcdef"
	)
	ctx := context.Background()

	var pv, seed string
	var nodes []string
	var failed bool

	getVolume := func(g Gomega) *miroirv1alpha1.MiroirVolume {
		var v miroirv1alpha1.MiroirVolume
		g.Expect(k8s.Get(ctx, client.ObjectKey{Name: pv}, &v)).To(Succeed())
		return &v
	}
	// kernelSecrets returns the secret each leg's kernel authenticates with.
	kernelSecrets := func() []string {
		GinkgoHelper()
		out := make([]string, 0, len(nodes))
		for _, node := range nodes {
			out = append(out, agentExec(ctx, node,
				"drbdsetup show "+pv+" | awk '$1 == \"shared-secret\" {gsub(/[\";]/, \"\", $2); print $2}' | sort -u"))
		}
		return out
	}
	expectDerived := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			d := getVolume(g).Spec.DRBD
			g.Expect(d.DerivedSecret).To(BeTrue())
			g.Expect(d.SharedSecret).To(BeEmpty())
			secrets := kernelSecrets()
			g.Expect(secrets[0]).To(HaveLen(48))
			g.Expect(secrets).To(HaveEach(secrets[0]), "both legs must hold the same secret")
		}).Should(Succeed())
	}
	scaleController := func(replicas int32) {
		GinkgoHelper()
		deploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: agentNamespace, Name: "miroir-controller"}}
		Expect(k8s.Patch(ctx, deploy, client.RawPatch("application/merge-patch+json",
			fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, replicas)))).To(Succeed())
		Eventually(func(g Gomega) {
			var pods corev1.PodList
			g.Expect(k8s.List(ctx, &pods, client.InNamespace(agentNamespace),
				client.MatchingLabels{"app.kubernetes.io/component": "controller"})).To(Succeed())
			g.Expect(pods.Items).To(HaveLen(int(replicas)))
			for i := range pods.Items {
				g.Expect(podReady(&pods.Items[i])).To(BeTrue())
			}
		}).Should(Succeed())
	}

	BeforeAll(func() {
		Expect(client.IgnoreAlreadyExists(k8s.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: ns},
		}))).To(Succeed())
	})
	AfterEach(func() { failed = failed || CurrentSpecReport().Failed() })
	AfterAll(func() {
		scaleController(1)
		if failed {
			GinkgoWriter.Printf("specs failed; leaving namespace %q for diagnostics\n", ns)
			return
		}
		_ = k8s.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	})

	It("derives the secret of a new volume from the cluster key", func() {
		Eventually(func(g Gomega) {
			var list miroirv1alpha1.MiroirNodeList
			g.Expect(k8s.List(ctx, &list)).To(Succeed())
			g.Expect(list.Items).NotTo(BeEmpty())
			for _, n := range list.Items {
				g.Expect(n.Status.DRBDKeyID).NotTo(BeEmpty(), "agent on %s must load the key", n.Name)
				g.Expect(n.Status.DRBDKeyID).To(Equal(list.Items[0].Status.DRBDKeyID))
			}
		}).Should(Succeed())

		Expect(k8s.Create(ctx, pvc(ns, "data", replicatedClass, "1Gi", nil))).To(Succeed())
		Expect(k8s.Create(ctx, pod(ns, "writer", "data"))).To(Succeed())
		eventuallyPodReady(ctx, ns, "writer")
		pv = boundPV(ctx, ns, "data")
		eventuallyMiroirVolumeReady(ctx, pv)
		seed = writeSeed(ns, "writer", "/data/seed")
		for _, rep := range getVolume(Default).Spec.Replicas {
			nodes = append(nodes, rep.Node)
		}
		expectDerived()
	})

	It("moves a volume with a plain secret to the cluster key without a disconnect", func() {
		// The controller would move the volume at once, so it is away while
		// the agents take up the plain secret of an older release.
		scaleController(0)
		Expect(k8s.Patch(ctx, &miroirv1alpha1.MiroirVolume{ObjectMeta: metav1.ObjectMeta{Name: pv}},
			client.RawPatch("application/merge-patch+json",
				fmt.Appendf(nil, `{"spec":{"drbd":{"derivedSecret":null,"sharedSecret":%q}}}`, plainSecret)))).To(Succeed())
		Eventually(kernelSecrets).Should(HaveEach(plainSecret))

		const mark = "miroir-e2e: moving the peer secret"
		for _, node := range nodes {
			agentExec(ctx, node, "echo '"+mark+"' > /dev/kmsg")
		}
		scaleController(1)
		expectDerived()
		for _, node := range nodes {
			log := agentExec(ctx, node, "dmesg | sed -n '/"+mark+"/,$p'")
			Expect(log).To(ContainSubstring(mark))
			for line := range strings.Lines(log) {
				if strings.Contains(line, pv) {
					Expect(line).NotTo(ContainSubstring("Connected ->"), "the link must stay up on %s", node)
				}
			}
		}
	})

	It("reconnects with the new secret and keeps the data", func() {
		peer := slices.IndexFunc(getVolume(Default).Spec.Replicas, func(r miroirv1alpha1.Replica) bool {
			return r.Node != nodes[0]
		})
		peerID := getVolume(Default).Spec.Replicas[peer].NodeID
		agentExec(ctx, nodes[0], fmt.Sprintf(
			"drbdsetup disconnect %[1]s %[2]d && drbdsetup connect %[1]s %[2]d", pv, peerID))
		Eventually(func() string {
			return agentExec(ctx, nodes[0], "drbdadm cstate "+pv)
		}).Should(Equal("Connected"))
		eventuallyMiroirVolumeReady(ctx, pv)
		Expect(sha(ns, "writer", "/data/seed")).To(Equal(seed))
		Expect(kubectlExec(ns, "writer", "echo ok > /data/after && cat /data/after")).To(Equal("ok"))
	})
})
