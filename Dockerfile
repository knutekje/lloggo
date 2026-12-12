# syntax=docker/dockerfile:1

# ---- build -----------------------------------------------------------------
# Runs on the build host's architecture and cross-compiles, so multi-arch
# builds (docker buildx --platform linux/amd64,linux/arm64) stay fast.
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/lloggo ./cmd/lloggo \
 && mkdir /out/data

# ---- runtime ---------------------------------------------------------------
# Nothing but the static binary: no shell, no package manager, no config file.
# Like the mediamtx image, `docker run -p 6020:6020 lloggo` is all it takes;
# every setting is an LLOGGO_* environment variable.
FROM scratch
COPY --from=build /out/lloggo /lloggo

# Data directory, owned by the runtime user so a fresh named volume (or an
# emptyDir) is writable without running as root. In Kubernetes mount the PVC
# here and set fsGroup: 65532.
COPY --from=build --chown=65532:65532 /out/data /data
ENV LLOGGO_DATA_DIR=/data
VOLUME /data

# Unprivileged numeric user (scratch has no /etc/passwd to resolve names).
USER 65532:65532

# 6020: client protocol    9090: /metrics, /livez, /readyz
EXPOSE 6020 9090

# scratch has no curl or shell, so the binary checks itself.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/lloggo", "healthcheck"]

ENTRYPOINT ["/lloggo"]
