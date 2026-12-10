# Python echo adapter

Third-language reference implementation of `pulseforge.adapter.v0.Adapter`.

## Generate stubs

From the repository root:

```bash
python3 -m grpc_tools.protoc -I. \
  --python_out=adapters/echo/python/gen \
  --grpc_python_out=adapters/echo/python/gen \
  contracts/adapter/v0/adapter.proto
```

## Run

```bash
cd adapters/echo/python
pip install -r requirements.txt
python echo_server.py --socket /tmp/pulseforge-echo-python.sock
```

Monotonic timestamps use `time.perf_counter()` from a process-local origin (same approximation as the Go adapter).