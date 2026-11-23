/*
Copyright 2026 The Kubernetes Authors.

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

package dynamicpodip

import (
	"context"
	"slices"
	"testing"

	compute "google.golang.org/api/compute/v0.beta"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	networkv1 "github.com/GoogleCloudPlatform/gke-networking-api/apis/network/v1"
	"github.com/GoogleCloudPlatform/k8s-cloud-provider/pkg/cloud/meta"
)

func TestPublishedPodCIDRStore(t *testing.T) {
	store := NewPublishedPodCIDRStore()
	if _, synced := store.Get("node-a"); synced {
		t.Fatalf("expected unsynced before first Update")
	}

	var notifications []string
	store.RegisterListener(func(nodeName string) {
		notifications = append(notifications, nodeName)
	})

	// Initial empty update still marks synced and notifies listeners once.
	store.Update("node-a", nil)
	got, synced := store.Get("node-a")
	if !synced || len(got) != 0 {
		t.Fatalf("Get(node-a) = (%v, %v), want (empty, true)", got, synced)
	}
	if len(notifications) != 1 || notifications[0] != "node-a" {
		t.Fatalf("notifications = %v, want [node-a]", notifications)
	}

	// Identical repeat update must not fire listeners again.
	store.Update("node-a", map[string][]string{})
	if len(notifications) != 1 {
		t.Fatalf("expected no notification on unchanged empty update, got %v", notifications)
	}

	// Non-empty update notifies and returns an isolated copy.
	store.Update("node-a", map[string][]string{"net-b": {"10.1.0.0/24"}})
	got, synced = store.Get("node-a")
	if !synced || !slices.Equal(got["net-b"], []string{"10.1.0.0/24"}) {
		t.Fatalf("Get(node-a) = (%v, %v), want net-b=[10.1.0.0/24]", got, synced)
	}
	got["net-b"][0] = "mutated"
	again, _ := store.Get("node-a")
	if again["net-b"][0] != "10.1.0.0/24" {
		t.Fatalf("store was mutated through Get slice: %v", again)
	}
	if len(notifications) != 2 {
		t.Fatalf("expected notification after CIDR change, got %v", notifications)
	}

	// Late-registered listener receives replay of already-synced nodes.
	var replayed []string
	store.RegisterListener(func(nodeName string) {
		replayed = append(replayed, nodeName)
	})
	if !slices.Equal(replayed, []string{"node-a"}) {
		t.Fatalf("replayed = %v, want [node-a]", replayed)
	}

	// Delete removes node-a from the store.
	store.Delete("node-a")
	if _, synced := store.Get("node-a"); synced {
		t.Fatalf("expected unsynced after Delete")
	}
}

func TestStatusController_ExternalIPAMExcludedAndStoreUpdated(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name         string
		ipamMode     *networkv1.IPAMModeType
		ipamMode6    *networkv1.IPAMModeType
		externalDHCP *bool
		stackType    networkv1.StackType
		nic1IPv4     bool
		nic1IPv6     string
		wantNNC      bool
		wantCIDRs    []string
	}{
		{
			name:      "external IPv4 L3 network neither wants NNC nor publishes alias range",
			ipamMode:  ptr.To(networkv1.ExternalMode),
			stackType: networkv1.IPv4StackType,
			nic1IPv4:  true,
			wantNNC:   false,
		},
		{
			name:         "external DHCPv4 L3 network neither wants NNC nor publishes alias range",
			externalDHCP: ptr.To(true),
			stackType:    networkv1.IPv4StackType,
			nic1IPv4:     true,
			wantNNC:      false,
		},
		{
			name:      "external IPv6 L3 network neither wants NNC nor publishes /112",
			ipamMode6: ptr.To(networkv1.ExternalMode),
			stackType: networkv1.IPv6StackType,
			nic1IPv4:  false,
			nic1IPv6:  testNIC1IPv6,
			wantNNC:   false,
		},
		{
			name:      "dual-stack network with external IPv4 and internal IPv6 publishes only IPv6 /112",
			ipamMode:  ptr.To(networkv1.ExternalMode),
			stackType: networkv1.DualStackType,
			nic1IPv4:  true,
			nic1IPv6:  testNIC1IPv6,
			wantNNC:   true,
			wantCIDRs: []string{cidrKey("default", testDefaultPod), cidrKey(testNetworkB, testNIC1IPv6Pods)},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := ipv6Fixture(ctx, t, tc.stackType, true, "", tc.nic1IPv6)
			if !tc.nic1IPv4 {
				inst, err := f.fakeGCE.Compute().Instances().Get(ctx, meta.ZonalKey(testNodeName, testZone))
				if err != nil {
					t.Fatalf("Failed to get fake GCE instance: %v", err)
				}
				inst.NetworkInterfaces[1].AliasIpRanges = nil
			}
			nw := readyL3Network(testNetworkB, testGNPB)
			nw.Spec.StackType = tc.stackType
			nw.Spec.IPAMMode = tc.ipamMode
			nw.Spec.IPAMMode6 = tc.ipamMode6
			nw.Spec.ExternalDHCP4 = tc.externalDHCP
			f.networkResolver.UpsertNetwork(nw)

			if err := f.statusCtrl.syncNode(testNodeName); err != nil {
				t.Fatalf("syncNode failed: %v", err)
			}

			nnc, ok := getNNC(ctx, t, f)
			if ok != tc.wantNNC {
				t.Fatalf("NNC present = %v, want %v", ok, tc.wantNNC)
			}
			if tc.wantNNC {
				if got := publishedCIDRs(nnc); !slices.Equal(got, sortedCopy(tc.wantCIDRs)) {
					t.Fatalf("published CIDRs = %v, want %v", got, sortedCopy(tc.wantCIDRs))
				}
			}

			byNet, synced := f.statusCtrl.PublishedCIDRs().Get(testNodeName)
			if !synced {
				t.Fatalf("expected PublishedCIDRs to be synced after syncNode")
			}
			if !tc.wantNNC && len(byNet[testNetworkB]) != 0 {
				t.Fatalf("expected no published CIDRs for external network %s, got %v", testNetworkB, byNet[testNetworkB])
			}

			f.statusCtrl.handleNodeDelete(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName}})
			if _, stillSynced := f.statusCtrl.PublishedCIDRs().Get(testNodeName); stillSynced {
				t.Fatalf("expected PublishedCIDRs to be removed on node delete")
			}
		})
	}
}

func TestNICEffectiveStackType_NetworkIPOnly(t *testing.T) {
	ifaces := toNetworkInterfaces([]*compute.NetworkInterface{
		{Name: "nic1", NetworkIP: "10.0.0.2"},
		{Name: "nic2", Ipv6Address: testNIC1IPv6},
		{Name: "nic3", NetworkIP: "10.0.0.3", Ipv6Address: testNIC1IPv6},
		{Name: "nic4"},
	})
	wants := []struct {
		want networkv1.StackType
		ok   bool
	}{
		{networkv1.IPv4StackType, true},
		{networkv1.IPv6StackType, true},
		{networkv1.DualStackType, true},
		{"", false},
	}
	for i, w := range wants {
		got, ok := ifaces[i].effectiveStackType()
		if got != w.want || ok != w.ok {
			t.Errorf("ifaces[%d].effectiveStackType() = (%q, %v), want (%q, %v)", i, got, ok, w.want, w.ok)
		}
	}
}
