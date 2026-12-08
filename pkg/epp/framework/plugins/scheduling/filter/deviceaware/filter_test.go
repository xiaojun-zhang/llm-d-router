/*
Copyright 2026 The llm-d Authors.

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

package deviceaware

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	testutils "github.com/llm-d/llm-d-router/test/utils"
)

const (
	variantCPU = "cpu"
	variantGPU = "gpu"
	noLoad     = int64(-1)
)

// endpointSpec describes a test endpoint: its accelerator-variant label (none
// when empty) and its in-flight request count (no attribute when noLoad).
type endpointSpec struct {
	name     string
	variant  string
	requests int64
}

func newEndpoint(spec endpointSpec) scheduling.Endpoint {
	meta := &fwkdl.EndpointMetadata{
		ID:     k8stypes.NamespacedName{Name: spec.name, Namespace: "default"},
		Labels: map[string]string{},
	}
	if spec.variant != "" {
		meta.Labels[defaultCPULabelKey] = spec.variant
	}
	attrs := fwkdl.NewAttributes()
	if spec.requests != noLoad {
		attrs.Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Requests: spec.requests})
	}
	return scheduling.NewEndpoint(meta, &fwkdl.Metrics{}, attrs)
}

func newEndpoints(specs []endpointSpec) []scheduling.Endpoint {
	endpoints := make([]scheduling.Endpoint, 0, len(specs))
	for _, spec := range specs {
		endpoints = append(endpoints, newEndpoint(spec))
	}
	return endpoints
}

func endpointNames(endpoints []scheduling.Endpoint) []string {
	names := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		names = append(names, endpoint.GetMetadata().ID.Name)
	}
	return names
}

func int64Ptr(v int64) *int64 { return &v }

func TestDeviceAwareWeightedFilter_Filter(t *testing.T) {
	tests := []struct {
		name      string
		ratio     int64
		endpoints []endpointSpec
		want      []string
	}{
		{
			name:      "no_candidates",
			ratio:     8,
			endpoints: nil,
			want:      []string{},
		},
		{
			name:  "cpu_only_pool_passes_through",
			ratio: 8,
			endpoints: []endpointSpec{
				{name: "cpu-a", variant: variantCPU, requests: 3},
				{name: "cpu-b", variant: variantCPU, requests: 0},
			},
			want: []string{"cpu-a", "cpu-b"},
		},
		{
			name:  "accelerator_only_pool_passes_through",
			ratio: 8,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 3},
				{name: "gpu-b", variant: variantGPU, requests: 1},
			},
			want: []string{"gpu-a", "gpu-b"},
		},
		{
			name:  "idle_pool_keeps_accelerators",
			ratio: 8,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 0},
				{name: "cpu-a", variant: variantCPU, requests: 0},
				{name: "cpu-b", variant: variantCPU, requests: 0},
			},
			want: []string{"gpu-a"},
		},
		{
			// 1 accelerator, 4 CPU, R=8: allowed = 1*4/(8*1) = 0.
			name:  "accelerator_load_below_budget_keeps_accelerators",
			ratio: 8,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 1},
				{name: "cpu-a", variant: variantCPU, requests: 0},
				{name: "cpu-b", variant: variantCPU, requests: 0},
				{name: "cpu-c", variant: variantCPU, requests: 0},
				{name: "cpu-d", variant: variantCPU, requests: 0},
			},
			want: []string{"gpu-a"},
		},
		{
			// allowed = 2*4/(8*1) = 1 and the CPU class has 0 in flight.
			name:  "cpu_load_below_budget_keeps_cpus",
			ratio: 8,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 2},
				{name: "cpu-a", variant: variantCPU, requests: 0},
				{name: "cpu-b", variant: variantCPU, requests: 0},
				{name: "cpu-c", variant: variantCPU, requests: 0},
				{name: "cpu-d", variant: variantCPU, requests: 0},
			},
			want: []string{"cpu-a", "cpu-b", "cpu-c", "cpu-d"},
		},
		{
			// allowed = 2*4/(8*1) = 1 and the CPU class has 1 in flight.
			name:  "cpu_load_at_budget_keeps_accelerators",
			ratio: 8,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 2},
				{name: "cpu-a", variant: variantCPU, requests: 1},
				{name: "cpu-b", variant: variantCPU, requests: 0},
				{name: "cpu-c", variant: variantCPU, requests: 0},
				{name: "cpu-d", variant: variantCPU, requests: 0},
			},
			want: []string{"gpu-a"},
		},
		{
			// Dynamo device_aware_group_uses_ratio_budget: allowed = 8*2/(2*2) = 4
			// and the CPU class total of 3 is below it, although cpu-a alone is not idle.
			name:  "budget_uses_class_totals",
			ratio: 2,
			endpoints: []endpointSpec{
				{name: "cpu-a", variant: variantCPU, requests: 3},
				{name: "cpu-b", variant: variantCPU, requests: 0},
				{name: "gpu-a", variant: variantGPU, requests: 4},
				{name: "gpu-b", variant: variantGPU, requests: 4},
			},
			want: []string{"cpu-a", "cpu-b"},
		},
		{
			// allowed = 3*1/(1*1) = 3 and the CPU class has 2 in flight.
			name:  "ratio_one_balances_per_endpoint_load",
			ratio: 1,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 3},
				{name: "cpu-a", variant: variantCPU, requests: 2},
			},
			want: []string{"cpu-a"},
		},
		{
			name:  "unlabeled_endpoints_are_accelerators",
			ratio: 1,
			endpoints: []endpointSpec{
				{name: "unlabeled", variant: "", requests: 0},
				{name: "cpu-a", variant: variantCPU, requests: 0},
			},
			want: []string{"unlabeled"},
		},
		{
			// The missing attribute counts as 0 in flight, so allowed = 2*1/(1*2) = 1.
			name:  "missing_load_counts_as_idle",
			ratio: 1,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 2},
				{name: "gpu-b", variant: variantGPU, requests: noLoad},
				{name: "cpu-a", variant: variantCPU, requests: noLoad},
			},
			want: []string{"cpu-a"},
		},
		{
			name:  "negative_load_counts_as_idle",
			ratio: 1,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 1},
				{name: "cpu-a", variant: variantCPU, requests: -5},
			},
			want: []string{"cpu-a"},
		},
		{
			// acceleratorInFlight = 2^63, so acceleratorInFlight * 2 = 2^64 saturates
			// to the uint64 maximum. A wrapping product would be 0 and keep the
			// accelerators.
			name:  "budget_product_saturates",
			ratio: 1,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: 1 << 62},
				{name: "gpu-b", variant: variantGPU, requests: 1 << 62},
				{name: "cpu-a", variant: variantCPU, requests: 1},
				{name: "cpu-b", variant: variantCPU, requests: 0},
			},
			want: []string{"cpu-a", "cpu-b"},
		},
		{
			// The accelerator total saturates to the uint64 maximum, so allowed is
			// about 6.1e18. A wrapping sum would give about 3.1e18, below the CPU load.
			name:  "class_total_saturates",
			ratio: 1,
			endpoints: []endpointSpec{
				{name: "gpu-a", variant: variantGPU, requests: math.MaxInt64},
				{name: "gpu-b", variant: variantGPU, requests: math.MaxInt64},
				{name: "gpu-c", variant: variantGPU, requests: math.MaxInt64},
				{name: "cpu-a", variant: variantCPU, requests: 4e18},
			},
			want: []string{"cpu-a"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			filter, err := NewDeviceAwareWeightedFilter("", parameters{AcceleratorToCPURatio: int64Ptr(test.ratio)})
			require.NoError(t, err)

			got := filter.Filter(testutils.NewTestContext(t), &scheduling.InferenceRequest{}, newEndpoints(test.endpoints))

			assert.Equal(t, test.want, endpointNames(got))
		})
	}
}

func TestDeviceAwareWeightedFilter_CustomCPUSelector(t *testing.T) {
	filter, err := NewDeviceAwareWeightedFilter("", parameters{
		CPUSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key:      "example.com/device",
			Operator: metav1.LabelSelectorOpIn,
			Values:   []string{"xeon", "epyc"},
		}}},
		AcceleratorToCPURatio: int64Ptr(1),
	})
	require.NoError(t, err)

	xeon := newEndpoint(endpointSpec{name: "xeon", requests: 0})
	xeon.GetMetadata().Labels["example.com/device"] = "xeon"
	// The default label no longer marks an endpoint as CPU.
	defaultLabelled := newEndpoint(endpointSpec{name: "default-labelled", variant: variantCPU, requests: 2})

	got := filter.Filter(testutils.NewTestContext(t), &scheduling.InferenceRequest{},
		[]scheduling.Endpoint{xeon, defaultLabelled})

	assert.Equal(t, []string{"xeon"}, endpointNames(got))
}

func TestDeviceAwareWeightedFilter_IgnoresUnexpectedAttributeType(t *testing.T) {
	filter, err := NewDeviceAwareWeightedFilter("", parameters{AcceleratorToCPURatio: int64Ptr(1)})
	require.NoError(t, err)

	gpu := newEndpoint(endpointSpec{name: "gpu-a", variant: variantGPU, requests: 1})
	cpu := newEndpoint(endpointSpec{name: "cpu-a", variant: variantCPU, requests: noLoad})
	cpu.Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 100})

	got := filter.Filter(testutils.NewTestContext(t), &scheduling.InferenceRequest{}, []scheduling.Endpoint{gpu, cpu})

	assert.Equal(t, []string{"cpu-a"}, endpointNames(got))
}

func TestDeviceAwareWeightedFilter_ReadsNamedProducer(t *testing.T) {
	filter, err := NewDeviceAwareWeightedFilter("", parameters{
		AcceleratorToCPURatio:    int64Ptr(1),
		InFlightLoadProducerName: "encode-load",
	})
	require.NoError(t, err)

	namedKey := attrconcurrency.InFlightLoadDataKey.WithNonEmptyProducerName("encode-load")
	gpu := newEndpoint(endpointSpec{name: "gpu-a", variant: variantGPU, requests: noLoad})
	gpu.Put(namedKey, &attrconcurrency.InFlightLoad{Requests: 1})
	// The default producer's count is not read.
	cpu := newEndpoint(endpointSpec{name: "cpu-a", variant: variantCPU, requests: 5})

	got := filter.Filter(testutils.NewTestContext(t), &scheduling.InferenceRequest{}, []scheduling.Endpoint{gpu, cpu})

	assert.Equal(t, []string{"cpu-a"}, endpointNames(got))
	assert.Equal(t, fwkplugin.DataDependencies{
		Required: map[fwkplugin.DataKey]any{namedKey: attrconcurrency.InFlightLoad{}},
	}, filter.Consumes())
}

// TestDeviceAwareWeightedFilter_ConvergesToRatio routes a stream of requests
// that never complete, picking the least-loaded endpoint of the kept class as
// the active-request scorer and max-score picker do, and checks that each
// accelerator endpoint ends up carrying ratio times the load of each CPU
// endpoint.
func TestDeviceAwareWeightedFilter_ConvergesToRatio(t *testing.T) {
	const ratio = 8
	filter, err := NewDeviceAwareWeightedFilter("", parameters{AcceleratorToCPURatio: int64Ptr(ratio)})
	require.NoError(t, err)

	names := []string{"gpu-a", "cpu-a", "cpu-b", "cpu-c", "cpu-d"}
	inFlight := map[string]int64{}
	endpoints := make([]scheduling.Endpoint, 0, len(names))
	for _, name := range names {
		variant := variantCPU
		if name == "gpu-a" {
			variant = variantGPU
		}
		endpoint := newEndpoint(endpointSpec{name: name, variant: variant, requests: noLoad})
		endpoint.Put(attrconcurrency.InFlightLoadDataKey, &fwkdl.DynamicAttribute{
			Get: func() fwkdl.Cloneable { return &attrconcurrency.InFlightLoad{Requests: inFlight[name]} },
		})
		endpoints = append(endpoints, endpoint)
	}

	ctx := testutils.NewTestContext(t)
	for range 120 {
		kept := filter.Filter(ctx, &scheduling.InferenceRequest{}, endpoints)
		require.NotEmpty(t, kept)
		target := kept[0].GetMetadata().ID.Name
		for _, endpoint := range kept[1:] {
			if name := endpoint.GetMetadata().ID.Name; inFlight[name] < inFlight[target] {
				target = name
			}
		}
		inFlight[target]++
	}

	assert.Equal(t, map[string]int64{"gpu-a": 80, "cpu-a": 10, "cpu-b": 10, "cpu-c": 10, "cpu-d": 10}, inFlight)
}

func TestFactory(t *testing.T) {
	tests := []struct {
		name       string
		jsonParams string
		wantRatio  uint64
	}{
		{
			name:       "defaults",
			jsonParams: `{}`,
			wantRatio:  defaultAcceleratorToCPURatio,
		},
		{
			name:       "explicit_parameters",
			jsonParams: `{"cpuSelector": {"matchLabels": {"example.com/device": "cpu"}}, "acceleratorToCPURatio": 12, "inFlightLoadProducerName": "encode-load"}`,
			wantRatio:  12,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p, err := Factory("encode-device-split", json.NewDecoder(bytes.NewBufferString(test.jsonParams)), nil)
			require.NoError(t, err)

			filter, ok := p.(*DeviceAwareWeightedFilter)
			require.True(t, ok)
			assert.Equal(t, fwkplugin.TypedName{Type: DeviceAwareWeightedFilterType, Name: "encode-device-split"}, filter.TypedName())
			assert.Equal(t, test.wantRatio, filter.ratio)
		})
	}
}

func TestFactory_NilParameters(t *testing.T) {
	p, err := Factory("", nil, nil)
	require.NoError(t, err)

	filter, ok := p.(*DeviceAwareWeightedFilter)
	require.True(t, ok)
	assert.Equal(t, DeviceAwareWeightedFilterType, filter.TypedName().Name)
	assert.Equal(t, "llm-d.ai/accelerator-variant=cpu", filter.cpuSelector.String())
}

func TestFactory_InvalidParameters(t *testing.T) {
	tests := []struct {
		name       string
		jsonParams string
	}{
		{
			name:       "zero_ratio",
			jsonParams: `{"acceleratorToCPURatio": 0}`,
		},
		{
			name:       "negative_ratio",
			jsonParams: `{"acceleratorToCPURatio": -1}`,
		},
		{
			name:       "non_integer_ratio",
			jsonParams: `{"acceleratorToCPURatio": 1.5}`,
		},
		{
			name:       "empty_cpu_selector",
			jsonParams: `{"cpuSelector": {}}`,
		},
		{
			name:       "invalid_cpu_selector_operator",
			jsonParams: `{"cpuSelector": {"matchExpressions": [{"key": "example.com/device", "operator": "Near", "values": ["cpu"]}]}}`,
		},
		{
			name:       "malformed_json",
			jsonParams: `{"acceleratorToCPURatio": `,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Factory("", json.NewDecoder(bytes.NewBufferString(test.jsonParams)), nil)
			assert.Error(t, err)
		})
	}
}
