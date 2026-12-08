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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

const (
	// DeviceAwareWeightedFilterType is the type of the DeviceAwareWeightedFilter.
	DeviceAwareWeightedFilterType = "device-aware-weighted-filter"

	// defaultCPULabelKey and defaultCPULabelValue form the default cpuSelector.
	defaultCPULabelKey   = "llm-d.ai/accelerator-variant"
	defaultCPULabelValue = "cpu"

	// defaultAcceleratorToCPURatio is the default acceleratorToCPURatio.
	defaultAcceleratorToCPURatio = 8
)

// parameters defines the parameters for DeviceAwareWeightedFilter.
type parameters struct {
	// CPUSelector selects the endpoints that run on CPU. Every other endpoint,
	// including one without the selected labels, is an accelerator endpoint.
	// Defaults to the label llm-d.ai/accelerator-variant=cpu.
	CPUSelector *metav1.LabelSelector `json:"cpuSelector,omitempty"`

	// AcceleratorToCPURatio is the number of in-flight requests an accelerator
	// endpoint carries for each in-flight request on a CPU endpoint when the
	// two classes are balanced. Must be at least 1. Defaults to 8.
	AcceleratorToCPURatio *int64 `json:"acceleratorToCPURatio,omitempty"`

	// InFlightLoadProducerName names the in-flight load producer instance to
	// consume from. Defaults to the default producer.
	InFlightLoadProducerName string `json:"inFlightLoadProducerName,omitempty"`
}

// compile-time type assertion
var _ scheduling.Filter = &DeviceAwareWeightedFilter{}
var _ plugin.ConsumerPlugin = &DeviceAwareWeightedFilter{}

// Factory defines the factory function for DeviceAwareWeightedFilter.
func Factory(name string, rawParameters *json.Decoder, _ plugin.Handle) (plugin.Plugin, error) {
	params := parameters{}
	if rawParameters != nil {
		if err := rawParameters.Decode(&params); err != nil {
			return nil, fmt.Errorf("failed to parse the parameters of the '%s' filter - %w", DeviceAwareWeightedFilterType, err)
		}
	}

	return NewDeviceAwareWeightedFilter(name, params)
}

// NewDeviceAwareWeightedFilter validates the given parameters and returns a
// new DeviceAwareWeightedFilter with the given name.
func NewDeviceAwareWeightedFilter(name string, params parameters) (*DeviceAwareWeightedFilter, error) {
	if name == "" {
		name = DeviceAwareWeightedFilterType
	}

	cpuSelector := params.CPUSelector
	if cpuSelector == nil {
		cpuSelector = &metav1.LabelSelector{MatchLabels: map[string]string{defaultCPULabelKey: defaultCPULabelValue}}
	}
	selector, err := metav1.LabelSelectorAsSelector(cpuSelector)
	if err != nil {
		return nil, fmt.Errorf("device-aware weighted filter has an invalid cpuSelector - %w", err)
	}
	if selector.Empty() {
		return nil, errors.New("device-aware weighted filter cpuSelector must select by at least one label")
	}

	ratio := int64(defaultAcceleratorToCPURatio)
	if params.AcceleratorToCPURatio != nil {
		ratio = *params.AcceleratorToCPURatio
	}
	if ratio < 1 {
		return nil, fmt.Errorf("device-aware weighted filter acceleratorToCPURatio must be at least 1, got %d", ratio)
	}

	return &DeviceAwareWeightedFilter{
		typedName:           plugin.TypedName{Type: DeviceAwareWeightedFilterType, Name: name},
		cpuSelector:         selector,
		ratio:               uint64(ratio),
		inFlightLoadDataKey: attrconcurrency.InFlightLoadDataKey.WithNonEmptyProducerName(params.InFlightLoadProducerName),
	}, nil
}

// DeviceAwareWeightedFilter keeps either the CPU endpoints or the accelerator
// endpoints of the candidates, so that a pool mixing both classes sends a
// request to the CPU class only while the CPU class is below its share of the
// in-flight load.
//
// With C CPU endpoints, A accelerator endpoints and ratio R, the CPU class is
// kept when its total in-flight request count is below
// acceleratorInFlight * C / (R * A), in saturating integer arithmetic;
// otherwise the accelerator class is kept. An idle pool therefore starts on
// the accelerator class. When the candidates hold only one class, all of them
// are returned.
// The in-flight request counts come from the inflight-load-producer data
// producer; an endpoint without the attribute counts as idle.
type DeviceAwareWeightedFilter struct {
	typedName           plugin.TypedName
	cpuSelector         labels.Selector
	ratio               uint64
	inFlightLoadDataKey plugin.DataKey
}

// TypedName returns the typed name of the plugin.
func (f *DeviceAwareWeightedFilter) TypedName() plugin.TypedName {
	return f.typedName
}

// Consumes returns the in-flight load attribute the filter reads.
func (f *DeviceAwareWeightedFilter) Consumes() plugin.DataDependencies {
	return plugin.DataDependencies{
		Required: map[plugin.DataKey]any{f.inFlightLoadDataKey: attrconcurrency.InFlightLoad{}},
	}
}

// Filter returns the CPU endpoints or the accelerator endpoints of the
// candidates, as described on DeviceAwareWeightedFilter.
func (f *DeviceAwareWeightedFilter) Filter(ctx context.Context, _ *scheduling.InferenceRequest,
	endpoints []scheduling.Endpoint) []scheduling.Endpoint {
	var cpuEndpoints, acceleratorEndpoints []scheduling.Endpoint
	var cpuInFlight, acceleratorInFlight uint64
	for _, endpoint := range endpoints {
		if f.isCPU(endpoint) {
			cpuEndpoints = append(cpuEndpoints, endpoint)
			cpuInFlight = saturatingAdd(cpuInFlight, f.inFlightRequests(ctx, endpoint))
		} else {
			acceleratorEndpoints = append(acceleratorEndpoints, endpoint)
			acceleratorInFlight = saturatingAdd(acceleratorInFlight, f.inFlightRequests(ctx, endpoint))
		}
	}

	if len(cpuEndpoints) == 0 || len(acceleratorEndpoints) == 0 {
		return endpoints
	}

	allowedCPUInFlight := saturatingMul(acceleratorInFlight, uint64(len(cpuEndpoints))) /
		saturatingMul(f.ratio, uint64(len(acceleratorEndpoints)))
	keepCPU := cpuInFlight < allowedCPUInFlight

	log.FromContext(ctx).V(logutil.DEBUG).Info("Selected endpoint device class",
		"cpuEndpoints", len(cpuEndpoints), "acceleratorEndpoints", len(acceleratorEndpoints),
		"cpuInFlight", cpuInFlight, "acceleratorInFlight", acceleratorInFlight,
		"allowedCPUInFlight", allowedCPUInFlight, "keepCPU", keepCPU)

	if keepCPU {
		return cpuEndpoints
	}
	return acceleratorEndpoints
}

func (f *DeviceAwareWeightedFilter) isCPU(endpoint scheduling.Endpoint) bool {
	metadata := endpoint.GetMetadata()
	if metadata == nil {
		return false
	}
	return f.cpuSelector.Matches(labels.Set(metadata.Labels))
}

func (f *DeviceAwareWeightedFilter) inFlightRequests(ctx context.Context, endpoint scheduling.Endpoint) uint64 {
	val, ok := endpoint.Get(f.inFlightLoadDataKey)
	if !ok {
		return 0
	}

	load, ok := val.(*attrconcurrency.InFlightLoad)
	if !ok || load == nil {
		log.FromContext(ctx).V(logutil.TRACE).Info("Ignoring in-flight load attribute",
			"endpoint", endpoint.String(), "attributeType", fmt.Sprintf("%T", val))
		return 0
	}
	if load.Requests < 0 {
		return 0
	}
	return uint64(load.Requests)
}

// saturatingAdd returns a+b, or math.MaxUint64 when the sum overflows.
func saturatingAdd(a, b uint64) uint64 {
	sum, carry := bits.Add64(a, b, 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return sum
}

// saturatingMul returns a*b, or math.MaxUint64 when the product overflows.
func saturatingMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}
