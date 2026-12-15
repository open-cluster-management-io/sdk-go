package v1alpha1

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	testingclock "k8s.io/utils/clock/testing"
	clusterv1alpha1 "open-cluster-management.io/api/cluster/v1alpha1"
	clusterv1beta1sdk "open-cluster-management.io/sdk-go/pkg/apis/cluster/v1beta1"
)

var (
	renderGroup1 = clusterv1beta1sdk.GroupKey{GroupName: "group1", GroupIndex: 0}
	renderGroup2 = clusterv1beta1sdk.GroupKey{GroupIndex: 1}
)

type renderTestCase struct {
	name           string
	strategy       clusterv1alpha1.RolloutStrategy
	groups         map[clusterv1beta1sdk.GroupKey]sets.Set[string]
	existing       []ClusterRolloutStatus
	outcomes       map[string]RenderOutcome
	expectToApply  []string
	expectInFlight []string
	expectTimeOut  []string
	expectBreach   bool
}

func progressive(maxConcurrency, maxFailures int, mandatory ...string) clusterv1alpha1.RolloutStrategy {
	s := clusterv1alpha1.RolloutStrategy{
		Type: clusterv1alpha1.Progressive,
		Progressive: &clusterv1alpha1.RolloutProgressive{
			MaxConcurrency: intstr.FromInt32(int32(maxConcurrency)),
			RolloutConfig: clusterv1alpha1.RolloutConfig{
				ProgressDeadline: "90s",
				MaxFailures:      intstr.FromInt32(int32(maxFailures)),
			},
		},
	}
	for _, name := range mandatory {
		s.Progressive.MandatoryDecisionGroups.MandatoryDecisionGroups = append(
			s.Progressive.MandatoryDecisionGroups.MandatoryDecisionGroups,
			clusterv1alpha1.MandatoryDecisionGroup{GroupName: name})
	}
	return s
}

func progressivePerGroupStrategy(maxFailures int, mandatory ...string) clusterv1alpha1.RolloutStrategy {
	s := clusterv1alpha1.RolloutStrategy{
		Type: clusterv1alpha1.ProgressivePerGroup,
		ProgressivePerGroup: &clusterv1alpha1.RolloutProgressivePerGroup{
			RolloutConfig: clusterv1alpha1.RolloutConfig{
				ProgressDeadline: "90s",
				MaxFailures:      intstr.FromInt32(int32(maxFailures)),
			},
		},
	}
	for _, name := range mandatory {
		s.ProgressivePerGroup.MandatoryDecisionGroups.MandatoryDecisionGroups = append(
			s.ProgressivePerGroup.MandatoryDecisionGroups.MandatoryDecisionGroups,
			clusterv1alpha1.MandatoryDecisionGroup{GroupName: name})
	}
	return s
}

func status(cluster string, group clusterv1beta1sdk.GroupKey, s RolloutStatus, lastTransition *metav1.Time) ClusterRolloutStatus {
	return ClusterRolloutStatus{ClusterName: cluster, GroupKey: group, Status: s, LastTransitionTime: lastTransition}
}

func TestGetRolloutClusterWithRenderOutcomes(t *testing.T) {
	oneGroup := map[clusterv1beta1sdk.GroupKey]sets.Set[string]{
		renderGroup1: sets.New[string]("cluster1", "cluster2", "cluster3", "cluster4"),
	}
	twoGroups := map[clusterv1beta1sdk.GroupKey]sets.Set[string]{
		renderGroup1: sets.New[string]("cluster1", "cluster2"),
		renderGroup2: sets.New[string]("cluster3", "cluster4"),
	}

	tests := []renderTestCase{
		{
			name:          "All applies every successful render and skips failed and pending ones",
			strategy:      clusterv1alpha1.RolloutStrategy{Type: clusterv1alpha1.All},
			groups:        oneGroup,
			outcomes:      map[string]RenderOutcome{"cluster2": RenderFailed, "cluster3": RenderPending},
			expectToApply: []string{"cluster1", "cluster4"},
		},
		{
			name:          "Progressive applies a healthy cluster first when a later render failed",
			strategy:      progressive(1, 0),
			groups:        oneGroup,
			outcomes:      map[string]RenderOutcome{"cluster4": RenderFailed},
			expectToApply: []string{"cluster1"},
		},
		{
			name:     "Progressive does not charge a failed render while the concurrency slots are full",
			strategy: progressive(1, 0),
			groups:   oneGroup,
			existing: []ClusterRolloutStatus{
				status("cluster1", renderGroup1, Progressing, &fakeTime_30s),
			},
			outcomes:       map[string]RenderOutcome{"cluster2": RenderFailed},
			expectInFlight: []string{"cluster1"},
		},
		{
			name:     "Progressive charges a failed render when the strategy reaches it",
			strategy: progressive(1, 0),
			groups:   oneGroup,
			existing: []ClusterRolloutStatus{
				status("cluster1", renderGroup1, Succeeded, &fakeTime_60s),
			},
			outcomes:     map[string]RenderOutcome{"cluster2": RenderFailed},
			expectBreach: true,
		},
		{
			name:          "Progressive tolerates a failed render within the budget without using a slot",
			strategy:      progressive(2, 1),
			groups:        oneGroup,
			outcomes:      map[string]RenderOutcome{"cluster2": RenderFailed},
			expectToApply: []string{"cluster1", "cluster3"},
		},
		{
			name:         "Progressive drops candidates selected earlier in a stage that breaches",
			strategy:     progressive(3, 0),
			groups:       oneGroup,
			outcomes:     map[string]RenderOutcome{"cluster2": RenderFailed},
			expectBreach: true,
		},
		{
			name:     "Progressive charges a failed render for an existing work that needs an update",
			strategy: progressive(4, 0),
			groups:   oneGroup,
			existing: []ClusterRolloutStatus{
				status("cluster1", renderGroup1, ToApply, nil),
			},
			outcomes:     map[string]RenderOutcome{"cluster1": RenderFailed},
			expectBreach: true,
		},
		{
			name:     "Progressive keeps an in-flight work in its slot when its next render fails",
			strategy: progressive(2, 0),
			groups:   oneGroup,
			existing: []ClusterRolloutStatus{
				status("cluster1", renderGroup1, Progressing, &fakeTime_30s),
			},
			outcomes:       map[string]RenderOutcome{"cluster1": RenderFailed},
			expectInFlight: []string{"cluster1"},
			expectToApply:  []string{"cluster2"},
		},
		{
			name:     "Progressive counts a cluster with a workload timeout and a failed render once",
			strategy: progressive(4, 1),
			groups:   oneGroup,
			existing: []ClusterRolloutStatus{
				status("cluster1", renderGroup1, TimeOut, &fakeTime_120s),
			},
			outcomes:      map[string]RenderOutcome{"cluster1": RenderFailed},
			expectToApply: []string{"cluster2", "cluster3", "cluster4"},
		},
		{
			name:          "Progressive pauses selection at a pending render without using the budget",
			strategy:      progressive(4, 0),
			groups:        oneGroup,
			outcomes:      map[string]RenderOutcome{"cluster2": RenderPending},
			expectToApply: []string{"cluster1"},
		},
		{
			name:     "Progressive mandatory group with a failed render blocks the other clusters",
			strategy: progressive(4, 2, "group1"),
			groups:   twoGroups,
			existing: []ClusterRolloutStatus{
				status("cluster2", renderGroup1, Succeeded, &fakeTime_60s),
			},
			outcomes:     map[string]RenderOutcome{"cluster1": RenderFailed},
			expectBreach: true,
		},
		{
			name:     "Progressive mandatory group with a pending render blocks the other clusters",
			strategy: progressive(4, 2, "group1"),
			groups:   twoGroups,
			existing: []ClusterRolloutStatus{
				status("cluster2", renderGroup1, Succeeded, &fakeTime_60s),
			},
			outcomes: map[string]RenderOutcome{"cluster1": RenderPending},
		},
		{
			name:     "ProgressivePerGroup mandatory group with a failed render blocks later groups",
			strategy: progressivePerGroupStrategy(2, "group1"),
			groups:   twoGroups,
			existing: []ClusterRolloutStatus{
				status("cluster2", renderGroup1, Succeeded, &fakeTime_60s),
			},
			outcomes:     map[string]RenderOutcome{"cluster1": RenderFailed},
			expectBreach: true,
		},
		{
			name:     "ProgressivePerGroup waits for a pending member when a failed render is tolerated",
			strategy: progressivePerGroupStrategy(1),
			groups:   twoGroups,
			existing: []ClusterRolloutStatus{
				status("cluster2", renderGroup1, Progressing, &fakeTime_30s),
			},
			outcomes:       map[string]RenderOutcome{"cluster1": RenderFailed},
			expectInFlight: []string{"cluster2"},
		},
		{
			name:     "ProgressivePerGroup moves on after a group completes with a tolerated failed render",
			strategy: progressivePerGroupStrategy(1),
			groups:   twoGroups,
			existing: []ClusterRolloutStatus{
				status("cluster2", renderGroup1, Succeeded, &fakeTime_60s),
			},
			outcomes:      map[string]RenderOutcome{"cluster1": RenderFailed},
			expectToApply: []string{"cluster3", "cluster4"},
		},
		{
			name:     "ProgressivePerGroup stops at a breaching group",
			strategy: progressivePerGroupStrategy(0),
			groups:   twoGroups,
			existing: []ClusterRolloutStatus{
				status("cluster2", renderGroup1, Succeeded, &fakeTime_60s),
			},
			outcomes:     map[string]RenderOutcome{"cluster1": RenderFailed},
			expectBreach: true,
		},
		{
			name:          "ProgressivePerGroup pauses at a pending render and later groups wait",
			strategy:      progressivePerGroupStrategy(0),
			groups:        twoGroups,
			outcomes:      map[string]RenderOutcome{"cluster2": RenderPending},
			expectToApply: []string{"cluster1"},
		},
		{
			name:          "No render outcomes behaves like GetRolloutCluster",
			strategy:      progressivePerGroupStrategy(0),
			groups:        twoGroups,
			expectToApply: []string{"cluster1", "cluster2"},
		},
	}

	RolloutClock = testingclock.NewFakeClock(fakeTime.Time)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tracker := clusterv1beta1sdk.NewPlacementDecisionClustersTrackerWithGroups(nil, &FakePlacementDecisionGetter{}, test.groups)
			handler, err := NewRolloutHandler(tracker, dummyWorkloadClusterRolloutStatusFunc)
			if err != nil {
				t.Fatal(err)
			}

			existing := append([]ClusterRolloutStatus{}, test.existing...)
			_, result, err := handler.GetRolloutClusterWithRenderOutcomes(test.strategy, existing, test.outcomes)
			if err != nil {
				t.Fatal(err)
			}

			var toApply, inFlight, timeOut []string
			for _, c := range result.ClustersToRollout {
				if c.Status == ToApply {
					toApply = append(toApply, c.ClusterName)
				} else {
					inFlight = append(inFlight, c.ClusterName)
				}
			}
			for _, c := range result.ClustersTimeOut {
				timeOut = append(timeOut, c.ClusterName)
			}

			if !reflect.DeepEqual(toApply, test.expectToApply) {
				t.Errorf("clusters to apply: expected %v, got %v", test.expectToApply, toApply)
			}
			if !reflect.DeepEqual(inFlight, test.expectInFlight) {
				t.Errorf("clusters in flight: expected %v, got %v", test.expectInFlight, inFlight)
			}
			if !reflect.DeepEqual(timeOut, test.expectTimeOut) {
				t.Errorf("clusters timed out: expected %v, got %v", test.expectTimeOut, timeOut)
			}
			if result.MaxFailureBreach != test.expectBreach {
				t.Errorf("max failure breach: expected %v, got %v", test.expectBreach, result.MaxFailureBreach)
			}
		})
	}
}

// TestRenderOutcomesMandatoryGroupWithoutCandidates shows the case that GetRolloutCluster lets
// through: a mandatory group whose failure is not a candidate or a timeout. With render outcomes,
// the breach blocks the ordinary groups.
func TestRenderOutcomesMandatoryGroupWithoutCandidates(t *testing.T) {
	RolloutClock = testingclock.NewFakeClock(fakeTime.Time)
	groups := map[clusterv1beta1sdk.GroupKey]sets.Set[string]{
		renderGroup1: sets.New[string]("cluster1"),
		renderGroup2: sets.New[string]("cluster2"),
	}
	tracker := clusterv1beta1sdk.NewPlacementDecisionClustersTrackerWithGroups(nil, &FakePlacementDecisionGetter{}, groups)
	handler, _ := NewRolloutHandler(tracker, dummyWorkloadClusterRolloutStatusFunc)

	for _, strategy := range []clusterv1alpha1.RolloutStrategy{
		progressive(1, 1, "group1"),
		progressivePerGroupStrategy(1, "group1"),
	} {
		_, result, err := handler.GetRolloutClusterWithRenderOutcomes(strategy, nil,
			map[string]RenderOutcome{"cluster1": RenderFailed})
		if err != nil {
			t.Fatal(err)
		}
		if !result.MaxFailureBreach || len(result.ClustersToRollout) != 0 {
			t.Errorf("%s: expected a breach that blocks cluster2, got %+v", strategy.Type, result)
		}
	}
}
