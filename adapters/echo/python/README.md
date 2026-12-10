# Python echo adapter

Third-language reference implementation of `pulseforge.adapter.v0.Adapter`.

## Generate stubs

From the repository root (needs network access to the Buf Schema Registry):

```bash
make proto-python
```

This runs `buf generate --template buf.gen.python.yaml` with pinned remote plugins.

## Run

```bash
cd adapters/echo/python
pip install -r requirements.txt
python echo_server.py --socket /tmp/pulseforge-echo-python.sock
```

Monotonic timestamps use `time.perf_counter()` from a process-local origin (same approximation as the Go adapter).