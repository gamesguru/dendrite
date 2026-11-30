#syntax=docker/dockerfile:1.28

# Complement image (SQLite). Zendrite requires the native Rezzy library, so
# every image links it and the MSC4521 endpoints are always compiled in.
#
# Build from the repo root with the sibling checkouts as named contexts:
#
#   docker build -f build/scripts/Complement.Dockerfile \
#     --build-context rezzy=../rezzy \
#     -t complement-dendrite:local .
#
# The Rust stage uses a glibc base (not Alpine/musl) because the Go build stage
# below is Debian; a musl static library would not link into it.
#
# The Go stage also expects a sibling gomatrixserverlib checkout at ../gmsl,
# which go.mod replaces.
FROM docker.io/rust:1.89-trixie AS rezzy-build
WORKDIR /rezzy
COPY --from=rezzy Cargo.toml Cargo.lock /rezzy/
COPY --from=rezzy README.md /rezzy/README.md
COPY --from=rezzy src /rezzy/src
COPY --from=rezzy tests /rezzy/tests
COPY --from=rezzy rezzy-cli /rezzy/rezzy-cli
COPY --from=rezzy rezzy-ffi /rezzy/rezzy-ffi
COPY --from=rezzy rezzy-json /rezzy/rezzy-json
COPY --from=rezzy rezzy-keyfile /rezzy/rezzy-keyfile
COPY --from=rezzy rezzy-log /rezzy/rezzy-log
COPY --from=rezzy rezzy-recon /rezzy/rezzy-recon
# Builds librezzy.a and writes target/pkgconfig/rezzy-ffi.pc with the real version.
RUN apt-get update && apt-get install -y make python3 \
    && make -C rezzy-ffi native

FROM golang:1.27-trixie AS build
RUN apt-get update && apt-get install -y sqlite3 pkg-config
WORKDIR /build

# gomatrixserverlib is developed alongside Dendrite; go.mod replaces it with
# ../gmsl, so make that sibling available at the same relative path here.
COPY --from=gmsl go.mod go.sum /gmsl/
COPY --from=gmsl *.go /gmsl/
COPY --from=gmsl fclient /gmsl/fclient
COPY --from=gmsl internal /gmsl/internal
COPY --from=gmsl spec /gmsl/spec
COPY --from=gmsl tokens /gmsl/tokens

ENV PKG_CONFIG_PATH=/rezzy/target/pkgconfig
# go.mod uses the Rezzy FFI from the checked-out submodule.
COPY --from=rezzy rezzy-ffi /rezzy/rezzy-ffi
COPY --from=rezzy rezzy-ffi/include /rezzy/include
COPY --from=rezzy-build /rezzy/target/release/librezzy.a /rezzy/target/release/librezzy.a
COPY --from=rezzy-build /rezzy/target/pkgconfig/rezzy-ffi.pc /rezzy/target/pkgconfig/rezzy-ffi.pc

# we will dump the binaries and config file to this location to ensure any local untracked files
# that come from the COPY . . file don't contaminate the build
RUN mkdir /zendrite

# The coverage-instrumented binary doubles the Go compile time; build it only
# when asked (--build-arg BUILD_COVER=1), which COVER=1 at runtime requires.
ARG BUILD_COVER=0

# Utilise Docker caching when downloading dependencies, this stops us needlessly
# downloading dependencies every time.
RUN --mount=target=. \
    --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -buildvcs=false -tags goolm,nodynamic -o /zendrite ./cmd/generate-config ./cmd/generate-keys ./cmd/zendrite && \
    if [ "$BUILD_COVER" = "1" ]; then \
      CGO_ENABLED=1 go build -buildvcs=false -tags goolm,nodynamic -cover -covermode=atomic -o /zendrite/zendrite-cover -coverpkg "codefloe.com/pat-s/zendrite/..." ./cmd/zendrite; \
    fi && \
    cp build/scripts/complement-cmd.sh /complement-cmd.sh

WORKDIR /zendrite
RUN ./generate-keys --private-key matrix_key.pem

ENV SERVER_NAME=localhost
ENV API=0
ENV COVER=0
EXPOSE 8008 8448

# At runtime, generate TLS cert based on the CA now mounted at /ca
# At runtime, replace the SERVER_NAME with what we are told
CMD ["/bin/sh", "-c", "./generate-keys -keysize 1024 --server $SERVER_NAME --tls-cert server.crt --tls-key server.key --tls-authority-cert /complement/ca/ca.crt --tls-authority-key /complement/ca/ca.key && \
    ./generate-config -server $SERVER_NAME --ci > zendrite.yaml && \
    cp /complement/ca/ca.crt /usr/local/share/ca-certificates/ && update-ca-certificates && \
    exec /complement-cmd.sh"]
