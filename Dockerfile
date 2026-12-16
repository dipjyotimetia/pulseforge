# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
#
# Typhon image: one static binary on distroless, running as nonroot.
# The same image runs `typhon run`, `controller`, `worker`, `correlator`
# and `provision`. Build for several platforms without emulation:
#
#   docker buildx build --platform linux/amd64,linux/arm64 -t typhon .

# Base images are pinned by multi-arch index digest so a re-pushed tag
# cannot change what is built; the tag is kept for readability. To refresh:
#   docker buildx imagetools inspect golang:1.27.5 --format '{{json .Manifest.Digest}}'
FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG VERSION=dev
ARG COMMIT=""
ARG DATE=""
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath \
      -ldflags "-s -w -X github.com/dipjyotimetia/typhon/internal/cli.Version=${VERSION} -X github.com/dipjyotimetia/typhon/internal/cli.Commit=${COMMIT} -X github.com/dipjyotimetia/typhon/internal/cli.Date=${DATE}" \
      -o /out/typhon ./cmd/typhon

# The sidecar adapters that are not part of the core binary. Only the demo
# image carries them.
FROM build AS sidecars
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w" -o /out/adapters/typhon-pubsub ./extensions/pubsub/cmd/typhon-pubsub && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w" -o /out/adapters/typhon-temporal ./extensions/temporal/cmd/typhon-temporal && \
    mkdir -p /out/plans && cp deploy/demo/plans/*.yaml /out/plans/ && \
    printf '{"adapters":[{"name":"pubsub","digest":"%s"},{"name":"temporal","digest":"%s"}]}\n' \
      "$(sha256sum /out/adapters/typhon-pubsub | cut -d' ' -f1)" \
      "$(sha256sum /out/adapters/typhon-temporal | cut -d' ' -f1)" > /out/plans/adapters.lock

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
LABEL org.opencontainers.image.source="https://github.com/dipjyotimetia/typhon" \
      org.opencontainers.image.description="Plan-driven load and journey engine" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/typhon /usr/local/bin/typhon
WORKDIR /home/nonroot
USER nonroot:nonroot
# 9090 is the controller's WorkerControl port, 9091 the correlator's.
EXPOSE 9090 9091
ENTRYPOINT ["/usr/local/bin/typhon"]
CMD ["--help"]

# The demo stack's image (deploy/demo): the core image plus the Pub/Sub and
# Temporal sidecars, and the demo plans with an adapters.lock that pins
# them. Build it with --target demo.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 AS demo
COPY --from=build /out/typhon /usr/local/bin/typhon
COPY --from=sidecars /out/adapters/ /usr/local/lib/typhon/
COPY --from=sidecars /out/plans/ /plans/
WORKDIR /home/nonroot
USER nonroot:nonroot
EXPOSE 9090 9091
ENTRYPOINT ["/usr/local/bin/typhon"]
CMD ["--help"]
