ARG RUSTIC_VERSION=v0.11.4
ARG RUSTIC_DIGEST=sha256:bb8e60aef240ca54ea1091f42f07d48f552edf8474062e55b5c72e7cdf3a9949

FROM ghcr.io/rustic-rs/rustic:${RUSTIC_VERSION}@${RUSTIC_DIGEST} AS rustic

# Stage 1 (Build)
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS builder

ARG TARGETPLATFORM
ARG BUILDPLATFORM
ARG TARGETOS
ARG TARGETARCH
ARG VERSION

RUN apk add --update --no-cache git make mailcap

WORKDIR /app/
COPY go.mod go.sum /app/
COPY . /app/

RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build \
    -ldflags="-s -w -X github.com/pyrohost/elytra/src/system.Version=$VERSION" \
    -v \
    -trimpath \
    -o elytra \
    ./src/cmd/elytra

RUN echo "ID=\"distroless\"" > /etc/os-release

# Stage 2 (Final)
FROM gcr.io/distroless/static:latest

COPY --from=builder /etc/os-release /etc/os-release
COPY --from=builder /etc/mime.types /etc/mime.types
COPY --from=builder /app/elytra /usr/bin/
COPY --from=rustic /rustic /usr/local/bin/rustic

COPY LICENSE ORIGINAL_LICENSE NOTICE /usr/share/doc/elytra/
COPY src/internal/ufs/LICENSE src/internal/ufs/go.LICENSE src/internal/ufs/godirwalk.LICENSE /usr/share/doc/elytra/ufs/

ENTRYPOINT ["/usr/bin/elytra"]
CMD ["--config", "/etc/elytra/config.yml"]

EXPOSE 8080 2022
