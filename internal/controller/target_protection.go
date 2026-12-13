/*
Copyright 2026.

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

package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	krknv1alpha1 "github.com/krkn-chaos/krkn-operator/api/v1alpha1"
)

const krknTargetRequestProtectionFinalizer = "krkn.krkn-chaos.dev/ai-target-protection"

// isActiveKrknAIRunConsumer reports whether a KrknAIRun still relies on its target
// request or owned kubeconfig secret. Once terminal (Succeeded, Failed, or Cancelled),
// target identity metadata has already been captured or workloads have stopped.
func isActiveKrknAIRunConsumer(run *krknv1alpha1.KrknAIRun) bool {
	if run == nil || run.Spec.TargetRequestID == "" {
		return false
	}
	switch run.Status.Phase {
	case aiRunPhaseSucceeded, aiRunPhaseFailed, aiRunPhaseCancelled:
		return false
	default:
		return true
	}
}

// isActiveKrknAIScenarioConsumer reports whether a child KrknScenarioRun spawned by
// KrknAIRun still depends on its referenced KrknTargetRequest.
func isActiveKrknAIScenarioConsumer(run *krknv1alpha1.KrknScenarioRun) bool {
	if run == nil || run.Spec.TargetRequestID == "" || !hasKrknAIRunOwner(run) {
		return false
	}
	if !run.DeletionTimestamp.IsZero() {
		return true
	}
	switch run.Status.Phase {
	case "Succeeded", "Failed", "PartiallyFailed", "Cancelled":
		return false
	default:
		return true
	}
}

func hasKrknAIRunOwner(obj metav1.Object) bool {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind == "KrknAIRun" {
			return true
		}
	}
	return false
}

// activeKrknAITargetRequests returns the set of KrknTargetRequest names currently held
// by active KrknAIRun resources or active KrknAIRun-owned KrknScenarioRun children.
// When disableKrknAI is true, it returns an empty set without listing or watching KrknAIRun.
func activeKrknAITargetRequests(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	disableKrknAI bool,
) (map[string]struct{}, error) {
	active := make(map[string]struct{})
	if disableKrknAI {
		return active, nil
	}

	var aiRuns krknv1alpha1.KrknAIRunList
	if err := reader.List(ctx, &aiRuns, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("failed to list KrknAIRuns before target lifecycle check: %w", err)
	}
	for i := range aiRuns.Items {
		run := &aiRuns.Items[i]
		if isActiveKrknAIRunConsumer(run) {
			active[run.Spec.TargetRequestID] = struct{}{}
		}
	}

	var scenarioRuns krknv1alpha1.KrknScenarioRunList
	if err := reader.List(ctx, &scenarioRuns, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("failed to list child KrknScenarioRuns before target lifecycle check: %w", err)
	}
	for i := range scenarioRuns.Items {
		sr := &scenarioRuns.Items[i]
		if isActiveKrknAIScenarioConsumer(sr) {
			active[sr.Spec.TargetRequestID] = struct{}{}
		}
	}

	return active, nil
}

// ensureTargetRequestProtectionFinalizer attaches the Krkn-AI consumer protection
// finalizer to targetRequestName when it exists and is not already terminating.
// Missing target requests are ignored so caller provisioning reports permanent errors normally.
func ensureTargetRequestProtectionFinalizer(
	ctx context.Context,
	c client.Client,
	namespace, targetRequestName string,
) error {
	if targetRequestName == "" {
		return nil
	}
	var target krknv1alpha1.KrknTargetRequest
	if err := c.Get(ctx, client.ObjectKey{Name: targetRequestName, Namespace: namespace}, &target); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to load KrknTargetRequest %q for protection: %w", targetRequestName, err)
	}
	if !target.DeletionTimestamp.IsZero() ||
		controllerutil.ContainsFinalizer(&target, krknTargetRequestProtectionFinalizer) {
		return nil
	}
	controllerutil.AddFinalizer(&target, krknTargetRequestProtectionFinalizer)
	if err := c.Update(ctx, &target); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to add protection finalizer to KrknTargetRequest %q: %w", targetRequestName, err)
	}
	return nil
}
