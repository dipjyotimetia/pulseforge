# Example scenarios

Copy one and change the URLs. Most run against `typhon mock-server`, a
local shop API with known latencies:

```sh
typhon mock-server &
typhon run examples/scenarios/rest-journey.yaml --html report.html
```

| File | Shows |
| --- | --- |
| [rest-journey.yaml](rest-journey.yaml) | Log in, browse, add to cart, check out; a captured token used by name; per-step thresholds |
| [ramp-stages.yaml](ramp-stages.yaml) | Open-loop ramp up, hold, ramp down; a threshold that aborts the run early |
| [spike.yaml](spike.yaml) | A sudden 20x spike and recovery |
| [soak-users.yaml](soak-users.yaml) | Closed-loop users with think time for an hour; an availability SLO |
| [csv-data.yaml](csv-data.yaml) | Rows from [users.csv](users.csv) as named variables; an `if` branch |
| [grpc.yaml](grpc.yaml) | gRPC unary calls |
| [websocket.yaml](websocket.yaml) | A WebSocket session: connect, send, wait for a reply, close |
| [upload.yaml](upload.yaml) | A multipart/form-data file upload (point it at your own endpoint) |
| [kafka.yaml](kafka.yaml) | Produce to Kafka and consume the same record back (`--lab` for an in-memory broker) |

`typhon validate <file>` checks a scenario without running it. Every file
here is compiled by the test suite (`internal/cli/examples_test.go`).
