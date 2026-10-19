/*
Copyright © contributors to CloudNativePG, established as
CloudNativePG a Series of LF Projects, LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

SPDX-License-Identifier: Apache-2.0
*/

package e2e

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/utils"
	"github.com/cloudnative-pg/cloudnative-pg/tests"
	clusterasserts "github.com/cloudnative-pg/cloudnative-pg/tests/internal/asserts/cluster"
	"github.com/cloudnative-pg/cloudnative-pg/tests/utils/clusterutils"
	"github.com/cloudnative-pg/cloudnative-pg/tests/utils/nodes"
	"github.com/cloudnative-pg/cloudnative-pg/tests/utils/pods"
	"github.com/cloudnative-pg/cloudnative-pg/tests/utils/run"
	"github.com/cloudnative-pg/cloudnative-pg/tests/utils/storage"
	"github.com/cloudnative-pg/cloudnative-pg/tests/utils/timeouts"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// This test covers a replica that is stuck Pending on a node it cannot be
// scheduled to, and whose PGDATA PVC is then deleted. This is what happens
// with node-local storage when a node is removed and a cleanup controller
// deletes the PVCs bound to it: a Pod that was never scheduled does not hold
// its PVCs back, so the PVC goes away while the Pod stays Pending. We force
// the Pending state by cordoning the node the PVC is pinned to.
var _ = Describe("Pending instance with a deleted PGDATA PVC", Serial,
	Label(tests.LabelDisruptive, tests.LabelSelfHealing), func() {
		const (
			level           = tests.High
			namespacePrefix = "pending-missing-pvc"
			sampleFile      = fixturesDir + "/base/cluster-storage-class.yaml.template"
			clusterName     = "postgresql-storage-class"
		)
		var namespace string

		BeforeEach(func() {
			if testLevelEnv.Depth < int(level) {
				Skip("Test depth is lower than the amount requested for this test")
			}
			// The test holds the recreated Pod in Pending by cordoning the node
			// its volumes are pinned to, which only works with node-local
			// storage. On the storage classes used by the cloud environments the
			// volume follows the Pod to another node and it never stays Pending.
			if !(IsKind() || IsK3D()) {
				Skip("This test only runs on kind or k3d clusters")
			}
		})

		AfterEach(func() {
			// Always uncordon, even on failure, so a cordoned node does not leak
			// into other specs.
			err := nodes.UncordonAll(env.Ctx, env.Client)
			Expect(err).ToNot(HaveOccurred())
		})

		It("recreates the instance from the primary", func() {
			collectPVCUIDs := func(instanceName string) map[string]string {
				GinkgoHelper()
				pvcs, err := storage.GetPVCList(env.Ctx, env.Client, namespace)
				Expect(err).ToNot(HaveOccurred(), "failed to list PVCs")

				result := map[string]string{}
				for i := range pvcs.Items {
					if pvcs.Items[i].Labels[utils.InstanceNameLabelName] == instanceName {
						result[pvcs.Items[i].Name] = string(pvcs.Items[i].UID)
					}
				}
				return result
			}

			By("creating a CNPG cluster", func() {
				var err error
				namespace, err = env.CreateUniqueTestNamespace(env.Ctx, env.Client, namespacePrefix)
				Expect(err).ToNot(HaveOccurred())
				clusterasserts.AssertCreateCluster(env, testTimeouts, namespace, clusterName, sampleFile)
			})

			var instanceName, cordonedNode string
			var originalPVCUIDs map[string]string

			By("cordoning a replica's node and deleting the replica pod", func() {
				replicas, err := clusterutils.GetReplicas(env.Ctx, env.Client, namespace, clusterName)
				Expect(err).ToNot(HaveOccurred(), "failed to get the list of replicas")
				Expect(replicas.Items).ToNot(BeEmpty())

				instanceName = replicas.Items[0].Name
				cordonedNode = replicas.Items[0].Spec.NodeName
				Expect(cordonedNode).ToNot(BeEmpty())

				originalPVCUIDs = collectPVCUIDs(instanceName)
				Expect(originalPVCUIDs).To(HaveKey(instanceName), "expected the PGDATA PVC of the instance")

				// The instance's PVs are pinned to the cordoned node (local-path with
				// WaitForFirstConsumer), so the recreated pod cannot be scheduled
				// anywhere and stays Pending.
				_, _, err = run.Run(fmt.Sprintf("kubectl cordon %v", cordonedNode))
				Expect(err).ToNot(HaveOccurred())

				err = pods.Delete(env.Ctx, env.Client, namespace, instanceName)
				Expect(err).ToNot(HaveOccurred(), "failed to delete the replica pod")
			})

			By("waiting for the instance to be stuck Pending", func() {
				Eventually(func(g Gomega) {
					var pod corev1.Pod
					err := env.Client.Get(env.Ctx,
						types.NamespacedName{Namespace: namespace, Name: instanceName}, &pod)
					g.Expect(err).ToNot(HaveOccurred())
					// Make sure this is the recreated pod, not the one being deleted.
					g.Expect(pod.DeletionTimestamp).To(BeNil())
					g.Expect(utils.IsPodUnschedulable(&pod)).To(BeTrue())
				}, 180).Should(Succeed())
			})

			By("deleting the PGDATA PVC of the Pending instance", func() {
				var pvc corev1.PersistentVolumeClaim
				err := env.Client.Get(env.Ctx,
					types.NamespacedName{Namespace: namespace, Name: instanceName}, &pvc)
				Expect(err).ToNot(HaveOccurred(), "failed to get the PGDATA PVC")
				err = env.Client.Delete(env.Ctx, &pvc)
				Expect(err).ToNot(HaveOccurred(), "failed to delete the PGDATA PVC")
			})

			By("recording a DeleteInstanceWithMissingPVC event on the Cluster", func() {
				Eventually(func(g Gomega) {
					eventList := corev1.EventList{}
					err := env.Client.List(env.Ctx, &eventList,
						ctrlclient.InNamespace(namespace),
						ctrlclient.MatchingFields{
							"involvedObject.kind": "Cluster",
							"involvedObject.name": clusterName,
						})
					g.Expect(err).ToNot(HaveOccurred())

					reasons := make([]string, 0, len(eventList.Items))
					for i := range eventList.Items {
						reasons = append(reasons, eventList.Items[i].Reason)
					}
					g.Expect(reasons).To(ContainElement("DeleteInstanceWithMissingPVC"))
				}, 180).Should(Succeed())
			})

			By("recreating every PVC of the instance with fresh UIDs", func() {
				// The instance keeps its name (serials are reused), so each PVC must
				// come back under the same name with a fresh UID, including the WAL
				// PVC that was not deleted by hand.
				Eventually(func(g Gomega) {
					currentUIDs := collectPVCUIDs(instanceName)
					g.Expect(currentUIDs).To(HaveLen(len(originalPVCUIDs)))
					for name, originalUID := range originalPVCUIDs {
						currentUID, ok := currentUIDs[name]
						g.Expect(ok).To(BeTrue(),
							"expected PVC %q to exist after recreation", name)
						g.Expect(currentUID).ToNot(Equal(originalUID),
							"PVC %q kept its original UID instead of being recreated", name)
					}
				}, 300).Should(Succeed())
			})

			By("scheduling the recreated instance onto a schedulable node", func() {
				Eventually(func(g Gomega) {
					var pod corev1.Pod
					err := env.Client.Get(env.Ctx,
						types.NamespacedName{Namespace: namespace, Name: instanceName}, &pod)
					g.Expect(err).ToNot(HaveOccurred())
					g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
					g.Expect(pod.Spec.NodeName).ToNot(Equal(cordonedNode))
				}, 300).Should(Succeed())
			})

			By("bringing the cluster back to healthy", func() {
				clusterasserts.AssertClusterIsReady(env, namespace, clusterName,
					testTimeouts[timeouts.ClusterIsReady])
			})
		})
	})
