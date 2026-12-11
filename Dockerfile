# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
#
# PulseForge image: one static binary on distroless, running as nonroot.
# The same image runs `pulseforge run`, `controller`, `worker`, `correlator`
# and `provision`. Build for several platforms without emulation:
#
#   docker buildx build --platform linux/amd64,linux/arm64 -t pulseforge .

# Base images are pinned by multi-arch index digest so a re-pushed tag
# cannot change what is built; the tag is kept for readability. To refresh:
#   docker buildx imagetools inspect golang:1.27.5 --format '{{json .Manifest.Digest}}'
FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:136941523eae697a27517a6ecc060bdb3638096779dc6159a0760eb4f784a0cd AS build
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
      -ldflags "-s -w -X github.com/dipjyotimetia/pulseforge/internal/cli.Version=${VERSION} -X github.com/dipjyotimetia/pulseforge/internal/cli.Commit=${COMMIT} -X github.com/dipjyotimetia/pulseforge/internal/cli.Date=${DATE}" \
      -o /out/pulseforge ./cmd/pulseforge

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
LABEL org.opencontainers.image.source="https://github.com/dipjyotimetia/pulseforge" \
      org.opencontainers.image.description="Plan-driven load and journey engine" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/pulseforge /usr/local/bin/pulseforge
WORKDIR /home/nonroot
USER nonroot:nonroot
# 9090 is the controller's WorkerControl port, 9091 the correlator's.
EXPOSE 9090 9091
ENTRYPOINT ["/usr/local/bin/pulseforge"]
CMD ["--help"]
