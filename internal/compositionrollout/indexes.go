/*
Copyright 2026 Ricardo Pinto.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package compositionrollout

import (
	"context"
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

// FieldIndexKubeconfig indexes CompositionRollout by the kubeconfig Secret name.
// An unset spec.kubeconfigSecretRef indexes spec.cluster.
const FieldIndexKubeconfig = "spec.kubeconfigSecretRef"

func setupIndexes(mgr ctrl.Manager) error {
	ctx := context.Background()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &rolloutsv1alpha1.CompositionRollout{}, FieldIndexKubeconfig, kubeconfigNameIndex); err != nil {
		return fmt.Errorf("index CompositionRollout kubeconfig: %w", err)
	}
	return nil
}

func kubeconfigNameIndex(raw client.Object) []string {
	cr, ok := raw.(*rolloutsv1alpha1.CompositionRollout)
	if !ok {
		return nil
	}
	name, _ := kubeconfigRef(cr, "")
	if name == "" {
		return nil
	}
	return []string{name}
}
