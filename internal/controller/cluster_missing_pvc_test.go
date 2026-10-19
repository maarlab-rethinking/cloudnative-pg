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

package controller

import (
	"context"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	schemeBuilder "github.com/cloudnative-pg/cloudnative-pg/internal/scheme"
	"github.com/cloudnative-pg/cloudnative-pg/pkg/postgres"
	"github.com/cloudnative-pg/cloudnative-pg/pkg/utils"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// failingReader is an API reader whose reads always fail with err
type failingReader struct {
	err error
}

func (f failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return f.err
}

func (f failingReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return f.err
}

var _ = Describe("Unschedulable instances whose PGDATA PVC no longer exists", func() {
	const (
		namespace    = "default"
		clusterName  = "cluster-example"
		primaryName  = clusterName + "-1"
		instanceName = clusterName + "-2"
	)

	// newMissingPVCReconciler builds a ClusterReconciler backed by a fake
	// client, which serves both as the cached client and as the API reader.
	newMissingPVCReconciler := func(
		interceptorFuncs interceptor.Funcs,
		initObjs ...client.Object,
	) (*ClusterReconciler, *record.FakeRecorder) {
		scheme := schemeBuilder.BuildWithAllKnownScheme()
		recorder := record.NewFakeRecorder(120)
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&apiv1.Cluster{}).
			WithIndex(&batchv1.Job{}, jobOwnerKey, jobOwnerIndexFunc).
			WithInterceptorFuncs(interceptorFuncs).
			WithObjects(initObjs...).
			Build()

		return &ClusterReconciler{
			Client:    fakeClient,
			apiReader: fakeClient,
			Scheme:    scheme,
			Recorder:  recorder,
		}, recorder
	}

	newCluster := func() *apiv1.Cluster {
		return &apiv1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: namespace},
			Spec: apiv1.ClusterSpec{
				Instances:  2,
				WalStorage: &apiv1.StorageConfiguration{},
			},
			Status: apiv1.ClusterStatus{
				CurrentPrimary: primaryName,
				TargetPrimary:  primaryName,
			},
		}
	}

	// unschedulablePod builds the instance Pod, which mounts its PGDATA and
	// WAL PVCs and has been marked as unschedulable by the scheduler.
	unschedulablePod := func() corev1.Pod {
		claimVolume := func(volumeName, claimName string) corev1.Volume {
			return corev1.Volume{
				Name: volumeName,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: claimName,
					},
				},
			}
		}

		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      instanceName,
				Namespace: namespace,
				UID:       types.UID(instanceName + "-uid"),
			},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					claimVolume("pgdata", instanceName),
					claimVolume("pg-wal", instanceName+apiv1.WalArchiveVolumeSuffix),
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{
					{
						Type:   corev1.PodScheduled,
						Status: corev1.ConditionFalse,
						Reason: corev1.PodReasonUnschedulable,
					},
				},
			},
		}
	}

	newPVC := func(name string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		}
	}

	exists := func(ctx context.Context, r *ClusterReconciler, obj client.Object) bool {
		err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		if apierrors.IsNotFound(err) {
			return false
		}
		Expect(err).ToNot(HaveOccurred())
		return true
	}

	It("deletes the Pod and the remaining PVCs of the instance", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		walPVC := newPVC(instanceName + apiv1.WalArchiveVolumeSuffix)

		r, recorder := newMissingPVCReconciler(interceptor.Funcs{}, &pod, walPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*walPVC}},
		}

		result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(Equal(&ctrl.Result{RequeueAfter: time.Second}))

		Expect(exists(ctx, r, &pod)).To(BeFalse())
		Expect(exists(ctx, r, walPVC)).To(BeFalse())
		Expect(recorder.Events).To(Receive(ContainSubstring("DeleteInstanceWithMissingPVC")))
	})

	It("deletes the instance when its PGDATA PVC is terminating", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		pgDataPVC := newPVC(instanceName)
		// A finalizer keeps the terminating PVC around in the fake client
		pgDataPVC.Finalizers = []string{"example.com/hold"}
		pgDataPVC.DeletionTimestamp = ptr.To(metav1.Now())

		r, _ := newMissingPVCReconciler(interceptor.Funcs{}, &pod, pgDataPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*pgDataPVC}},
		}

		result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).ToNot(BeNil())
		Expect(exists(ctx, r, &pod)).To(BeFalse())
	})

	It("leaves the instance alone when all its PVCs exist", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		pgDataPVC := newPVC(instanceName)
		walPVC := newPVC(instanceName + apiv1.WalArchiveVolumeSuffix)

		r, recorder := newMissingPVCReconciler(interceptor.Funcs{}, &pod, pgDataPVC, walPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs: corev1.PersistentVolumeClaimList{
				Items: []corev1.PersistentVolumeClaim{*pgDataPVC, *walPVC},
			},
		}

		result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(BeNil())
		Expect(exists(ctx, r, &pod)).To(BeTrue())
		Expect(exists(ctx, r, pgDataPVC)).To(BeTrue())
		Expect(exists(ctx, r, walPVC)).To(BeTrue())
		Expect(recorder.Events).ToNot(Receive())
	})

	// An instance that is missing only a WAL or a tablespace PVC still holds
	// its PGDATA, so the operator does not delete it on its own.
	It("leaves the instance alone when only its WAL PVC is missing", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		pgDataPVC := newPVC(instanceName)

		r, _ := newMissingPVCReconciler(interceptor.Funcs{}, &pod, pgDataPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*pgDataPVC}},
		}

		result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(BeNil())
		Expect(exists(ctx, r, &pod)).To(BeTrue())
		Expect(exists(ctx, r, pgDataPVC)).To(BeTrue())
	})

	It("leaves the instance alone when the cache has not seen its PGDATA PVC yet", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		pgDataPVC := newPVC(instanceName)
		walPVC := newPVC(instanceName + apiv1.WalArchiveVolumeSuffix)

		// The API server has the PGDATA PVC, the cached list does not
		r, recorder := newMissingPVCReconciler(interceptor.Funcs{}, &pod, pgDataPVC, walPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*walPVC}},
		}

		result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(BeNil())
		Expect(exists(ctx, r, &pod)).To(BeTrue())
		Expect(exists(ctx, r, pgDataPVC)).To(BeTrue())
		Expect(exists(ctx, r, walPVC)).To(BeTrue())
		Expect(recorder.Events).ToNot(Receive())
	})

	It("leaves the instance alone when the API server cannot confirm that its PGDATA PVC is gone",
		func(ctx SpecContext) {
			cluster := newCluster()
			pod := unschedulablePod()
			walPVC := newPVC(instanceName + apiv1.WalArchiveVolumeSuffix)

			r, recorder := newMissingPVCReconciler(interceptor.Funcs{}, &pod, walPVC)
			// The cached client keeps working, only the uncached read fails
			apiServerErr := apierrors.NewServiceUnavailable("the API server is not reachable")
			r.apiReader = failingReader{err: apiServerErr}
			resources := &managedResources{
				instances: corev1.PodList{Items: []corev1.Pod{pod}},
				pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*walPVC}},
			}

			result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
			Expect(err).To(MatchError(apiServerErr))
			Expect(result).To(BeNil())
			Expect(exists(ctx, r, &pod)).To(BeTrue())
			Expect(exists(ctx, r, walPVC)).To(BeTrue())
			Expect(recorder.Events).ToNot(Receive())
		})

	DescribeTable(
		"never deletes the primary",
		func(ctx SpecContext, currentPrimary, targetPrimary string) {
			cluster := newCluster()
			cluster.Status.CurrentPrimary = currentPrimary
			cluster.Status.TargetPrimary = targetPrimary
			pod := unschedulablePod()

			r, _ := newMissingPVCReconciler(interceptor.Funcs{}, &pod)
			resources := &managedResources{
				instances: corev1.PodList{Items: []corev1.Pod{pod}},
			}

			result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
			Expect(err).ToNot(HaveOccurred())
			Expect(result).To(BeNil())
			Expect(exists(ctx, r, &pod)).To(BeTrue())
		},
		Entry("current primary", instanceName, instanceName),
		Entry("target primary", primaryName, instanceName),
	)

	It("does not touch the PVCs when the Pod has been replaced", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		walPVC := newPVC(instanceName + apiv1.WalArchiveVolumeSuffix)

		var preconditionUID *types.UID
		r, _ := newMissingPVCReconciler(interceptor.Funcs{
			Delete: func(
				ctx context.Context,
				c client.WithWatch,
				obj client.Object,
				opts ...client.DeleteOption,
			) error {
				if _, ok := obj.(*corev1.Pod); ok {
					deleteOpts := client.DeleteOptions{}
					deleteOpts.ApplyOptions(opts)
					if deleteOpts.Preconditions != nil {
						preconditionUID = deleteOpts.Preconditions.UID
					}
					// What the API server answers when the UID does not match
					return apierrors.NewConflict(
						schema.GroupResource{Resource: "pods"}, obj.GetName(), nil)
				}
				return c.Delete(ctx, obj, opts...)
			},
		}, &pod, walPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*walPVC}},
		}

		result, err := r.deleteInstanceWithMissingPgDataPVC(ctx, cluster, resources, &pod)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(Equal(&ctrl.Result{RequeueAfter: time.Second}))
		Expect(preconditionUID).To(HaveValue(Equal(pod.UID)))
		Expect(exists(ctx, r, walPVC)).To(BeTrue())
	})

	It("leaves a Pending Pod alone until the scheduler marks it unschedulable", func(ctx SpecContext) {
		cluster := newCluster()
		pod := unschedulablePod()
		pod.Status.Conditions = nil

		r, _ := newMissingPVCReconciler(interceptor.Funcs{}, &pod)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
		}

		result, err := r.processUnschedulableInstances(ctx, cluster, resources)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(BeNil())
		Expect(exists(ctx, r, &pod)).To(BeTrue())
	})

	It("deletes the instance instead of rolling out its Pod", func(ctx SpecContext) {
		// This pins the ordering inside processUnschedulableInstances: a rollout
		// would recreate the Pod on the same missing PVC and keep the rest of
		// the instance, leaving it Pending.
		cluster := newCluster()
		cluster.Annotations = map[string]string{utils.ClusterRestartAnnotationName: "2026-01-01T00:00:00Z"}
		pod := unschedulablePod()
		walPVC := newPVC(instanceName + apiv1.WalArchiveVolumeSuffix)
		Expect(isPodNeedingRollout(ctx, &pod, cluster).required).To(BeTrue())

		r, recorder := newMissingPVCReconciler(interceptor.Funcs{}, &pod, walPVC)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
			pvcs:      corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{*walPVC}},
		}

		result, err := r.processUnschedulableInstances(ctx, cluster, resources)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(Equal(&ctrl.Result{RequeueAfter: time.Second}))
		Expect(exists(ctx, r, &pod)).To(BeFalse())
		Expect(exists(ctx, r, walPVC)).To(BeFalse())
		Expect(recorder.Events).To(Receive(ContainSubstring("DeleteInstanceWithMissingPVC")))
	})

	It("recovers the instance even though not all instances are active", func(ctx SpecContext) {
		// This pins the gate ordering: the Pending Pod makes allInstancesAreActive()
		// false, so the recovery must happen before reconcileResources returns at
		// the active-instances gate.
		cluster := newCluster()
		pod := unschedulablePod()

		r, _ := newMissingPVCReconciler(interceptor.Funcs{}, cluster, &pod)
		resources := &managedResources{
			instances: corev1.PodList{Items: []corev1.Pod{pod}},
		}
		Expect(resources.allInstancesAreActive()).To(BeFalse())

		_, err := r.reconcileResources(ctx, cluster, resources, postgres.PostgresqlStatusList{})
		Expect(err).ToNot(HaveOccurred())
		Expect(cluster.Status.Phase).ToNot(Equal(apiv1.PhaseWaitingForInstancesToBeActive))
		Expect(exists(ctx, r, &pod)).To(BeFalse())
	})
})
