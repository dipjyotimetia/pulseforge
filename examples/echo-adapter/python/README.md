# Python echo adapter

Third-language reference implementation of `pulseforge.adapter.v0.Adapter`.

## Generate stubs

From the repository root (needs network access to the Buf Schema Registry):

```bash
make proto-python
```

This runs `buf generate --template buf.gen.python.yaml` with pinned remote plugins.
The generated modules import each other as `contracts.adapter.v0`, so `gen`
must be on `PYTHONPATH` when the server runs. The stubs need protobuf 7.36.2
or later at run time (`requirements.txt`).

## Run

```bash
cd examples/echo-adapter/python
pip install -r requirements.txt
PYTHONPATH=gen python echo_server.py --socket /tmp/pulseforge-echo-python.sock
```

Monotonic timestamps use `time.perf_counter()` from a process-local origin (same approximation as the Go adapter).