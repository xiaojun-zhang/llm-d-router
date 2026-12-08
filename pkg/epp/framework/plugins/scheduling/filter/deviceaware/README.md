# Device-Aware Weighted Filter Plugin

**Type:** `device-aware-weighted-filter`

This plugin splits a pool that mixes CPU endpoints and accelerator endpoints by in-flight load. It keeps the CPU endpoints only while they carry less than a ratio-weighted share of the load, and keeps the accelerator endpoints otherwise. It targets the `encode` profile of heterogeneous E/PD and E/P/D deployments, where vision encoders run on host CPUs next to GPU encoders and a CPU encoder takes several times longer per request.

Enable this Alpha plugin with the EPP command-line flag `--allow-experimental-plugins=true`.
See [Alpha Plugin CLI Flag](../../../README.md#alpha-plugin-cli-flag---allow-experimental-plugins).

## What it does

For each scheduling cycle, the plugin divides the candidates into two classes:

- CPU endpoints: the endpoints whose labels match `cpuSelector`.
- Accelerator endpoints: every other endpoint, including endpoints without the selected labels.

When the candidates hold only one class, the plugin returns all of them. Otherwise it sums the in-flight request count of each class and computes the CPU budget in integer arithmetic, saturating instead of overflowing:

```text
allowedCPUInFlight = acceleratorInFlight * cpuEndpoints / (acceleratorToCPURatio * acceleratorEndpoints)
```

The plugin returns the CPU endpoints when `cpuInFlight < allowedCPUInFlight`, and the accelerator endpoints otherwise. An idle pool starts on the accelerator endpoints. Under sustained load each accelerator endpoint carries about `acceleratorToCPURatio` times the in-flight requests of each CPU endpoint.

The plugin does not pick an endpoint inside the returned class. Follow it with `active-request-scorer` and `max-score-picker` to send the request to the least-loaded endpoint of that class. The budget and the selection match the `device-aware-weighted` router mode of [Dynamo](https://github.com/ai-dynamo/dynamo/pull/7215), which sends each request to one encoder.

The in-flight count of an endpoint covers every request the EPP routed to it and has not seen complete. For an encode endpoint the count lasts until the end of the response stream, so it also covers the prefill and decode time of the request. An endpoint without the in-flight attribute counts as idle.

## Inputs consumed

The plugin consumes `InFlightLoadDataKey` (`InFlightLoad`), the per-endpoint in-flight load snapshot maintained by the `inflight-load-producer` data producer, and reads its `Requests` count. It reads the endpoint labels for `cpuSelector`.

## Configuration

| Parameter                  | Required | Description |
|----------------------------|----------|-------------|
| `cpuSelector`              | no       | Kubernetes label selector (`matchLabels`, `matchExpressions`) that marks CPU endpoints. Must select by at least one label. Default `matchLabels: {llm-d.ai/accelerator-variant: cpu}`. |
| `acceleratorToCPURatio`    | no       | Integer of at least 1: the in-flight requests an accelerator endpoint carries for each in-flight request on a CPU endpoint when the classes are balanced. Default `8`. Set it near the ratio of an accelerator endpoint's request throughput to a CPU endpoint's. |
| `inFlightLoadProducerName` | no       | Name of the in-flight load producer instance to consume from. Defaults to the default producer. |

**Configuration Example:**

```yaml
plugins:
  - type: encode-filter
  - type: inflight-load-producer
  - type: device-aware-weighted-filter
    parameters:
      acceleratorToCPURatio: 8
  - type: active-request-scorer
  - type: max-score-picker
schedulingProfiles:
  - name: encode
    plugins:
      - pluginRef: encode-filter
      - pluginRef: device-aware-weighted-filter
      - pluginRef: active-request-scorer
      - pluginRef: max-score-picker
```

## Limitations

- The EPP selects an endpoint and increments its in-flight count in separate steps, so concurrent scheduling cycles can read the same counts and send a few more requests to one class than the budget allows.
- Each EPP replica counts only the requests it routed, unless the in-flight load is shared across replicas.

## See also

The `utilization-filter` plugin drops endpoints whose in-flight request count or model-server metrics exceed fixed caps. The `label-selector-filter` plugin keeps only the endpoints that match a label selector.
