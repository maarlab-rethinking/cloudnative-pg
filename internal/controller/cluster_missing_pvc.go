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

	"github.com/cloudnative-pg/machinery/pkg/log"
	corev1 "k8s.io/api/core/v1"
	apierrs "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/cloudnative-pg/cloudnative-pg/pkg/reconciler/persistentvolumeclaim"
)

// deleteInstanceWithMissingPgDataPVC deletes an instance whose Pod cannot be
// scheduled because its PGDATA PVC no longer exists, so that the instance is
// recreated from the primary through the normal join path.
//
// This happens with node-local storage when a node is removed: the Pod is
// recreated Pending on a PVC pinned to the departed node, and the PVC is then
// deleted (by hand or by a cleanup controller). A Pod that was never
// scheduled does not hold the PVC back through the pvc-protection finalizer,
// so the PVC goes away while the Pod stays Pending forever, and the
// active-instances gate in reconcileResources never lets the operator replace
// it.
//
// Only the PGDATA PVC is considered. Once it is gone the instance has nothing
// left to preserve, and recreating it from the primary loses nothing. An
// instance that is missing only a WAL or a tablespace PVC still holds its
// PGDATA (this happens, for example, when a new volume type is added while
// the instance has no Pod), so deleting it is left to the user, through the
// alpha.cnpg.io/unrecoverable annotation.
//
// The pod argument must be unschedulable. The current primary and the target
// primary are never deleted. It returns a non-nil result when the caller
// should requeue.
func (r *ClusterReconciler) deleteInstanceWithMissingPgDataPVC(
	ctx context.Context,
	cluster *apiv1.Cluster,
	resources *managedResources,
	pod *corev1.Pod,
) (*ctrl.Result, error) {
	contextLogger := log.FromContext(ctx).WithValues("podName", pod.Name)
	pgDataPVCName := persistentvolumeclaim.NewPgDataCalculator().GetName(pod.Name)

	if !persistentvolumeclaim.IsUsedByPodSpec(pod.Spec, pgDataPVCName) ||
		persistentvolumeclaim.IsPgDataPVCAvailable(pod.Name, resources.pvcs.Items) {
		return nil, nil
	}

	if pod.Name == cluster.Status.CurrentPrimary || pod.Name == cluster.Status.TargetPrimary {
		// This state lasts until a failover moves the primary elsewhere, and
		// the reconciliation loop comes back here every second meanwhile.
		contextLogger.Debug(
			"Refusing to delete the primary instance even if its PGDATA PVC no longer exists",
			"pvcName", pgDataPVCName,
			"currentPrimary", cluster.Status.CurrentPrimary,
			"targetPrimary", cluster.Status.TargetPrimary,
		)
		return nil, nil
	}

	// The PVC list comes from the informer cache, which may not yet contain a
	// PVC that was just created: the join path creates the PVCs right before
	// the Pod, and the two informers are not synchronized with each other.
	// Deleting the instance is not reversible, so confirm with the API server
	// that the PVC is really gone.
	available, err := r.isPVCAvailableInAPIServer(ctx, pod.Namespace, pgDataPVCName)
	if err != nil {
		return nil, err
	}
	if available {
		contextLogger.Debug(
			"PGDATA PVC missing from the cache but present in the API server, waiting for the cache",
			"pvcName", pgDataPVCName,
		)
		return nil, nil
	}

	contextLogger.Warning(
		"Deleting unschedulable instance whose PGDATA PVC no longer exists",
		"pvcName", pgDataPVCName,
	)

	// The UID precondition makes sure that we delete the very Pod we
	// evaluated, and not a newer Pod with the same name.
	if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil {
		if apierrs.IsConflict(err) {
			contextLogger.Info("The Pod has been replaced in the meantime, skipping its deletion")
			return &ctrl.Result{RequeueAfter: time.Second}, nil
		}
		if !apierrs.IsNotFound(err) {
			return nil, err
		}
	}

	// Remove the rest of the instance (any other PVC, the Jobs) so that it
	// is recreated from scratch instead of being reattached to what is left.
	if err := r.ensureInstanceIsDeleted(ctx, cluster, pod.Name); err != nil {
		return nil, err
	}

	r.Recorder.Eventf(cluster, "Normal", "DeleteInstanceWithMissingPVC",
		"Deleted instance %v: its Pod could not be scheduled and its PGDATA PVC %v no longer exists",
		pod.Name, pgDataPVCName)

	// We deleted the Pod and the PVCs. Give time to the informer cache to notice that.
	return &ctrl.Result{RequeueAfter: time.Second}, nil
}

// isPVCAvailableInAPIServer reads the PVC from the API server, bypassing the
// informer cache, and reports whether it exists and is not being deleted.
func (r *ClusterReconciler) isPVCAvailableInAPIServer(
	ctx context.Context,
	namespace, name string,
) (bool, error) {
	var pvc corev1.PersistentVolumeClaim
	err := r.apiReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pvc)
	if apierrs.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return pvc.DeletionTimestamp == nil, nil
}
