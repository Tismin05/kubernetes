/*
Copyright The Kubernetes Authors.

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

package volumebinding

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/utils/ptr"
)

type countingStorageCapacityLister struct {
	copyingCapacityLister
	calls atomic.Int32
	err   error
}

func (l *countingStorageCapacityLister) List(selector labels.Selector) ([]*storagev1.CSIStorageCapacity, error) {
	l.calls.Add(1)
	if l.err != nil {
		return nil, l.err
	}
	return l.copyingCapacityLister.List(selector)
}

func TestStorageCapacityLookupPromotion(t *testing.T) {
	nodeA := makeNode("node-a").withLabel(nodeLabelKey, "node-a").Node
	nodeB := makeNode("node-b").withLabel(nodeLabelKey, "node-b").Node
	class := waitClassWithProvisioner
	small := makeCapacity("small", class, nodeA, "20Gi", "2Gi")
	large := makeCapacity("large", class, nodeA, "20Gi", "")
	other := makeCapacity("other", class, nodeB, "20Gi", "")
	mismatchedExpr := makeCapacity("expression-mismatch", class, nil, "20Gi", "")
	mismatchedExpr.NodeTopology = &metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{{Key: nodeLabelKey, Operator: metav1.LabelSelectorOpIn, Values: []string{"node-b"}}},
	}

	type query struct {
		node    *v1.Node
		size    string
		want    *storagev1.CSIStorageCapacity
		indexed bool
	}
	for _, tc := range []struct {
		name    string
		caps    []*storagev1.CSIStorageCapacity
		queries []query
	}{
		{"budget exhausted by early hits",
			[]*storagev1.CSIStorageCapacity{small, other, large},
			[]query{{nodeA, "2Gi", small, false}, {nodeA, "1.5Gi", small, false}, {nodeA, "1Gi", small, false}, {nodeA, "512Mi", small, true}}},
		{"budget exhausted mid-scan",
			[]*storagev1.CSIStorageCapacity{small, other, large},
			[]query{{nodeA, "1Gi", small, false}, {nodeA, "8Gi", large, true}, {nodeA, "2Gi", small, true}}},
		{"reuse within the matching capacity range",
			[]*storagev1.CSIStorageCapacity{other, small, large},
			[]query{{nodeA, "8Gi", large, false}, {nodeA, "10Gi", large, false}, {nodeA, "20Gi", large, false}, {nodeA, "2Gi", small, true}}},
		{"second node",
			[]*storagev1.CSIStorageCapacity{small, other, large},
			[]query{{nodeA, "1Gi", small, false}, {nodeB, "1Gi", other, true}, {nodeA, "1Gi", small, true}}},
		{"expression mismatch before a match",
			[]*storagev1.CSIStorageCapacity{mismatchedExpr, large},
			[]query{{nodeA, "8Gi", large, true}, {nodeB, "8Gi", mismatchedExpr, true}}},
		{"single full miss",
			[]*storagev1.CSIStorageCapacity{small, other, large},
			[]query{{nodeA, "21Gi", nil, false}}},
		{"empty snapshot", nil, []query{{nodeA, "1Gi", nil, true}, {nodeB, "1Gi", nil, true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lister := &countingStorageCapacityLister{copyingCapacityLister: copyingCapacityLister{items: tc.caps}}
			binder := &volumeBinder{csiStorageCapacityLister: lister}
			lookup := &storageCapacityLookup{}
			classes := map[string][]*v1.PersistentVolume{class: nil}
			for _, q := range tc.queries {
				got, err := lookup.find(binder, klog.Background(), classes, class, q.node, resource.MustParse(q.size))
				if err != nil || got != q.want {
					t.Fatalf("node %s, request %s: got %v, err %v, want %v", q.node.Name, q.size, got, err, q.want)
				}
				if indexed := lookup.index.Load() != nil; indexed != q.indexed {
					t.Fatalf("node %s, request %s: index built = %t, want %t", q.node.Name, q.size, indexed, q.indexed)
				}
			}
			if calls := lister.calls.Load(); calls != 1 {
				t.Errorf("capacity list calls = %d, want 1", calls)
			}
			if lookup.index.Load() != nil && lookup.capacities != nil {
				t.Errorf("indexed lookup still retains the full capacity snapshot")
			}
		})
	}
}

func TestStorageCapacityLookupListError(t *testing.T) {
	lister := &countingStorageCapacityLister{err: errors.New("capacity cache unavailable")}
	binder := &volumeBinder{csiStorageCapacityLister: lister}
	lookup := &storageCapacityLookup{}
	classes := map[string][]*v1.PersistentVolume{waitClassWithProvisioner: nil}
	var filters sync.WaitGroup
	for i := range 16 {
		filters.Go(func() {
			node := makeNode(fmt.Sprintf("node-%d", i)).Node
			got, err := lookup.find(binder, klog.Background(), classes, waitClassWithProvisioner, node, resource.MustParse("1Gi"))
			if got != nil || !errors.Is(err, lister.err) {
				t.Errorf("capacity lookup = %v, %v, want nil, %v", got, err, lister.err)
			}
		})
	}
	filters.Wait()
	if calls := lister.calls.Load(); calls != 1 {
		t.Errorf("capacity list calls = %d, want 1", calls)
	}
}

func TestStorageCapacityLookupConcurrent(t *testing.T) {
	class := waitClassWithProvisioner
	nodes := make([]*v1.Node, 32)
	caps := make([]*storagev1.CSIStorageCapacity, len(nodes))
	for i := range nodes {
		name := fmt.Sprintf("node-%d", i)
		nodes[i] = makeNode(name).withLabel(nodeLabelKey, name).Node
		caps[i] = makeCapacity(name, class, nodes[i], "20Gi", "")
	}
	lister := &countingStorageCapacityLister{copyingCapacityLister: copyingCapacityLister{items: caps}}
	binder := &volumeBinder{csiStorageCapacityLister: lister}
	lookup := &storageCapacityLookup{}
	classes := map[string][]*v1.PersistentVolume{class: nil}
	start := make(chan struct{})
	var filters sync.WaitGroup
	for i, node := range nodes {
		filters.Go(func() {
			<-start
			for _, size := range []string{"2Gi", "10Gi", "20Gi"} {
				got, err := lookup.find(binder, klog.Background(), classes, class, node, resource.MustParse(size))
				if err != nil || got != caps[i] {
					t.Errorf("node %s, request %s: got %v, err %v, want %v", node.Name, size, got, err, caps[i])
				}
			}
		})
	}
	close(start)
	filters.Wait()
	if calls := lister.calls.Load(); calls != 1 || lookup.index.Load() == nil {
		t.Errorf("capacity list calls = %d, index built = %t, want one list and index built", calls, lookup.index.Load() != nil)
	}
}

func TestStorageCapacityLookupMatchesLinearScan(t *testing.T) {
	logger := klog.Background()
	classNames := []string{"class-a", "class-b"}
	nodes := []*v1.Node{
		makeNode("node-a").withLabel("zone", "a").withLabel("empty", "").Node,
		makeNode("node-b").withLabel("zone", "b").Node,
		makeNode("unlabeled").Node,
	}
	requirements := []metav1.LabelSelectorRequirement{
		{Key: "zone", Operator: metav1.LabelSelectorOpIn, Values: []string{"a", "b"}},
		{Key: "zone", Operator: metav1.LabelSelectorOpNotIn, Values: []string{"a"}},
		{Key: "zone", Operator: metav1.LabelSelectorOpExists},
		{Key: "zone", Operator: metav1.LabelSelectorOpDoesNotExist},
	}
	topologies := []*metav1.LabelSelector{
		nil,
		{},
		{MatchLabels: map[string]string{"zone": "a"}},
		{MatchLabels: map[string]string{"empty": ""}},
		{MatchExpressions: requirements[0:1]},
		{MatchExpressions: requirements[1:2]},
		{MatchExpressions: requirements[2:3]},
		{MatchExpressions: requirements[3:4]},
		{MatchLabels: map[string]string{"zone": "a"}, MatchExpressions: requirements[1:2]},
	}
	sizes := []resource.Quantity{resource.MustParse("0"), resource.MustParse("1Gi"), resource.MustParse("1.5Gi"), resource.MustParse("20Gi"), resource.MustParse("50Gi")}
	classes := map[string][]*v1.PersistentVolume{classNames[0]: nil, classNames[1]: nil}
	rng := rand.New(rand.NewPCG(144144, 144514))
	for trial := range 256 {
		capacities := make([]*storagev1.CSIStorageCapacity, rng.IntN(33))
		for i := range capacities {
			capacity := makeCapacity(fmt.Sprintf("capacity-%d", i), classNames[rng.IntN(len(classNames))], nil, "", "")
			capacity.NodeTopology = topologies[rng.IntN(len(topologies))]
			if rng.IntN(4) != 0 {
				capacity.Capacity = ptr.To(sizes[rng.IntN(len(sizes))])
			}
			if rng.IntN(4) == 0 {
				capacity.MaximumVolumeSize = ptr.To(sizes[rng.IntN(len(sizes))])
			}
			capacities[i] = capacity
		}
		binder := &volumeBinder{csiStorageCapacityLister: &copyingCapacityLister{items: capacities}}
		lookup := &storageCapacityLookup{}
		for i := range 20 {
			class := classNames[rng.IntN(len(classNames))]
			node := nodes[0]
			if i >= 6 {
				node = nodes[rng.IntN(len(nodes))]
			}
			quantity := sizes[rng.IntN(len(sizes))]
			var want *storagev1.CSIStorageCapacity
			for _, capacity := range capacities {
				if capacity.StorageClassName == class && capacitySufficient(capacity, quantity) && binder.nodeHasAccess(logger, node, capacity) {
					want = capacity
					break
				}
			}
			got, err := lookup.find(binder, logger, classes, class, node, quantity)
			if err != nil || got != want {
				t.Fatalf("trial %d query %d for %s/%s, request %s: got %v, err %v, want %v", trial, i, class, node.Name, quantity.String(), got, err, want)
			}
		}
	}
}

type bindCallback struct {
	SchedulerVolumeBinder
	check func()
}

func (b bindCallback) BindPodVolumes(_ context.Context, _ *v1.Pod, _ *PodVolumes) error {
	b.check()
	return nil
}

func TestPreBindReleasesCapacitySnapshot(t *testing.T) {
	const nodeName = "node-a"
	state := framework.NewCycleState()
	volumeState := &stateData{
		podVolumeClaims:  &PodVolumeClaims{capacityLookup: &storageCapacityLookup{}},
		podVolumesByNode: map[string]*PodVolumes{nodeName: {}},
	}
	state.Write(stateKey, volumeState)
	checked := false
	plugin := VolumeBinding{Binder: bindCallback{check: func() {
		checked = true
		if volumeState.podVolumeClaims != nil {
			t.Error("cycle still refers to volume claims when binding starts")
		}
	}}}
	if status := plugin.PreBind(context.Background(), state, makePod("pod").Pod, nodeName); !status.IsSuccess() {
		t.Fatal(status.AsError())
	}
	if !checked {
		t.Error("binder did not run")
	}
}
