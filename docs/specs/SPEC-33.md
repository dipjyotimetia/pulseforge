# SPEC-33: Importers

**Milestone:** M6  
**Depends on:** SPEC-08, SPEC-31

## Scope

Turn two foreign text formats into PulseForge scenario YAML that `compiler.Validate` accepts. The subset is deliberate and small.

## Interfaces

Package `importer`.

| Function | Input | Output |
| --- | --- | --- |
| `Vegeta(text string) (string, error)` | Vegeta targets: `METHOD url` per non-empty line, `#` comments ignored | One scenario, one HTTP step template per line |
| `K6(text string) (string, error)` | Lines containing `http.get("url")` or `http.post("url"` | One scenario, one step per call |

YAML shape (both importers), matching `cli` starter scenario:

```yaml
name: imported
seed: 1
hardEnd: 30s
allowHosts: [127.0.0.1]
scenarios:
  - name: imported
    workload: constant:1/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      - name: step1
        op: http
        kind: get
        url: http://127.0.0.1:8080/
        timeout: 2s
      - end: true
```

`kind` is the lowercased HTTP method (`get`, `post`). One step per imported request, then a single `end: true`. `compiler.Validate` must return no diagnostics.

Blank input returns an error. Vegeta lines that are not `METHOD` plus URL return an error naming the line number.

## Behaviour

- Importers do not perform HTTP.
- Output is stable: methods uppercased, URLs trimmed, no trailing spaces.
- `compiler.Validate` on the emitted YAML returns no diagnostics.

## Acceptance

- Two vegeta lines become two steps and validate.
- A k6 script with `http.get` and `http.post` becomes two steps and validates.
- A vegeta line without a URL fails.

## Tasks

- [ ] Parsers.
- [ ] Validation tests against `compiler.Validate`.
