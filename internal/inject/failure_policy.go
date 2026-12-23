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

package inject

import (
	"slices"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
)

const (
	// FailurePolicyRuleFastFail names the JobSet FailurePolicyRule terminating immediately on fast-fail exit codes.
	FailurePolicyRuleFastFail = "TrainingFastFail"

	// FailurePolicyRuleIgnorePreemption names the JobSet FailurePolicyRule exempting pod disruptions from maxRestarts.
	FailurePolicyRuleIgnorePreemption = "TrainingIgnorePreemption"
)

// InjectJobSetFailurePolicy enhances an external JobSet with Kubernetes PodFailurePolicy rules
// and matching JobSet FailurePolicy rules for fast-fail exit codes and/or preemption restart exemption.
// Returns (mutated, skippedDueToRestartPolicy).
func InjectJobSetFailurePolicy(
	js *jobsetv1alpha2.JobSet,
	fastFailExitCodes []int32,
	ignorePreemptionRestarts bool,
) (mutated bool, skippedOnFailure bool) {
	if js == nil || (len(fastFailExitCodes) == 0 && !ignorePreemptionRestarts) {
		return false, false
	}

	// Kubernetes requires PodSpec.RestartPolicy == Never whenever Job.Spec.PodFailurePolicy is set.
	// Inspect every ReplicatedJob first so we never partially mutate a JobSet whose jobs use OnFailure.
	for i := range js.Spec.ReplicatedJobs {
		rp := js.Spec.ReplicatedJobs[i].Template.Spec.Template.Spec.RestartPolicy
		if rp != "" && rp != corev1.RestartPolicyNever {
			return false, true
		}
	}

	var pfpRules []batchv1.PodFailurePolicyRule
	if len(fastFailExitCodes) > 0 {
		sortedCodes := slices.Clone(fastFailExitCodes)
		slices.Sort(sortedCodes)
		sortedCodes = slices.Compact(sortedCodes)
		pfpRules = append(pfpRules, batchv1.PodFailurePolicyRule{
			Action: batchv1.PodFailurePolicyActionFailJob,
			OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
				Operator: batchv1.PodFailurePolicyOnExitCodesOpIn,
				Values:   sortedCodes,
			},
		})
	}
	if ignorePreemptionRestarts {
		pfpRules = append(pfpRules, batchv1.PodFailurePolicyRule{
			Action: batchv1.PodFailurePolicyActionFailJob,
			OnPodConditions: []batchv1.PodFailurePolicyOnPodConditionsPattern{{
				Type:   corev1.DisruptionTarget,
				Status: corev1.ConditionTrue,
			}},
		})
	}

	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		if rj.Template.Spec.Template.Spec.RestartPolicy == "" {
			rj.Template.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
		}
		if rj.Template.Spec.PodFailurePolicy == nil {
			rj.Template.Spec.PodFailurePolicy = &batchv1.PodFailurePolicy{}
		}
		for _, rule := range pfpRules {
			if !hasEquivalentPodFailureRule(rj.Template.Spec.PodFailurePolicy.Rules, rule) {
				rj.Template.Spec.PodFailurePolicy.Rules = append(rj.Template.Spec.PodFailurePolicy.Rules, *rule.DeepCopy())
				mutated = true
			}
		}
	}

	if js.Spec.FailurePolicy == nil {
		js.Spec.FailurePolicy = &jobsetv1alpha2.FailurePolicy{}
	}

	var injectedRules []jobsetv1alpha2.FailurePolicyRule
	if len(fastFailExitCodes) > 0 && !hasJobSetRule(js.Spec.FailurePolicy.Rules, FailurePolicyRuleFastFail) {
		injectedRules = append(injectedRules, jobsetv1alpha2.FailurePolicyRule{
			Name:                        FailurePolicyRuleFastFail,
			Action:                      jobsetv1alpha2.FailJobSet,
			OnJobFailureReasons:         []string{batchv1.JobReasonPodFailurePolicy},
			OnJobFailureMessagePatterns: []string{"failed with exit code"},
		})
	}
	if ignorePreemptionRestarts && !hasJobSetRule(js.Spec.FailurePolicy.Rules, FailurePolicyRuleIgnorePreemption) {
		injectedRules = append(injectedRules, jobsetv1alpha2.FailurePolicyRule{
			Name:                        FailurePolicyRuleIgnorePreemption,
			Action:                      jobsetv1alpha2.RestartJobSetAndIgnoreMaxRestarts,
			OnJobFailureReasons:         []string{batchv1.JobReasonPodFailurePolicy},
			OnJobFailureMessagePatterns: []string{string(corev1.DisruptionTarget)},
		})
	}
	if len(injectedRules) > 0 {
		// Prepend so fast-fail and preemption rules are evaluated before any generic catch-all rule.
		js.Spec.FailurePolicy.Rules = append(injectedRules, js.Spec.FailurePolicy.Rules...)
		mutated = true
	}
	return mutated, false
}

func hasJobSetRule(rules []jobsetv1alpha2.FailurePolicyRule, name string) bool {
	for i := range rules {
		if rules[i].Name == name {
			return true
		}
	}
	return false
}

func hasEquivalentPodFailureRule(rules []batchv1.PodFailurePolicyRule, want batchv1.PodFailurePolicyRule) bool {
	for i := range rules {
		r := &rules[i]
		if r.Action != want.Action {
			continue
		}
		if want.OnExitCodes != nil && r.OnExitCodes != nil &&
			r.OnExitCodes.ContainerName == want.OnExitCodes.ContainerName &&
			r.OnExitCodes.Operator == want.OnExitCodes.Operator &&
			slices.Equal(r.OnExitCodes.Values, want.OnExitCodes.Values) {
			return true
		}
		if len(want.OnPodConditions) > 0 && slices.Equal(r.OnPodConditions, want.OnPodConditions) {
			return true
		}
	}
	return false
}
