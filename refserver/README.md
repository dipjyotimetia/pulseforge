# refserver proto

This directory holds only the reference server's gRPC Echo contract
(`gen/v0/echo.proto`) and its generated Go package. It stays at this path
because the Buf breaking check (category FILE) protects its file path and
`go_package`. `internal/refserver` and `internal/mockserver` import it.

- The binary is [`cmd/refserver`](../cmd/refserver/README.md).
- The server code is `internal/refserver`.
