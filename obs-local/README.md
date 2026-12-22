# Local RF3 telemetry smoke test
From repository root, run `docker compose -f obs-local/compose.yaml up -d`. Wait for both `http://127.0.0.1:19300/api/datasources/proxy/uid/tempo/ready` and `http://127.0.0.1:19300/api/datasources/proxy/uid/pyro/ready` to return 200. This disposable setup permits anonymous local viewing. Do not expose it.

```sh
ORA_OBS_SMOKE=1 OTEL_TRACES_SAMPLER=parentbased_always_on OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:19317 PYROSCOPE_SERVER_ADDRESS=http://127.0.0.1:19340 go test -count=1 -v -run '^TestGatewayRoutesRealRaftThroughLeaderAndControlPlaneLoss$' ./cmd/api-gateway
```

In Grafana Explore use Tempo with the printed trace ID, or Pyroscope CPU with `{service_name="oracache-rf3"}`. This test needs full sampling. For independent services set OTEL_TRACES_SAMPLER=parentbased_traceidratio and OTEL_TRACES_SAMPLER_ARG=0.001 as a starting point. Use a private OTLP endpoint. The test shares one process for all roles; do not infer per-service CPU costs. Stop with `docker compose -f obs-local/compose.yaml down` (ephemeral data).
