# Zendrite

<img src="website/public/favicon.svg" width="120" align="right" alt="Zendrite logo">

Zendrite is a second-generation Matrix homeserver written in Go, designed to be efficient, reliable, and scalable.

[![Liberapay receives](https://img.shields.io/liberapay/receives/pat-s.svg?logo=liberapay)](https://liberapay.com/pat-s/)

> Forked from [element-hq/dendrite](https://github.com/element-hq/dendrite) in February 2026

The existing Dendrite Matrix rooms are used for chatting:

- [![#dendrite:matrix.org](https://img.shields.io/matrix/dendrite%3Amatrix.org?fetchMode=summary&logo=matrix&label=%23dendrite%3Amatrix.org&color=orange)](https://matrix.to/#/#dendrite:matrix.org) for general project discussion and support
- [![#dendrite-dev:matrix.org](https://img.shields.io/matrix/dendrite-dev%3Amatrix.org?fetchMode=summary&logo=matrix&label=%23dendrite-dev%3Amatrix.org&color=orange)](https://matrix.to/#/#dendrite-dev:matrix.org) for chat about development specifically

## Getting Started

See the [documentation site](https://zendrite.pat-s.me) for installation, administration, and development guides.

## Linting

Initialize the Rezzy submodule before running `make lint`, which builds its native library:

```bash
git submodule update --init --depth 1 rezzy
```

Install Staticcheck and golangci-lint, then add the Go binary directory to your PATH:

```bash
go install honnef.co/go/tools/cmd/staticcheck@latest
curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b "$(go env GOPATH)/bin" v2.16.0
go_bin="$(go env GOBIN)"
export PATH="${go_bin:-$(go env GOPATH)/bin}:$(go env GOPATH)/bin:$PATH"

staticcheck -version
golangci-lint version
make lint
```

To add the Go binary directory to PATH in future Bash sessions:

```bash
echo 'go_bin="$(go env GOBIN)"
export PATH="${go_bin:-$(go env GOPATH)/bin}:$(go env GOPATH)/bin:$PATH"' >> ~/.bashrc
```

## Downloads

- **Container images:**
  - [Docker Hub](https://hub.docker.com/r/pats22/zendrite)
  - [Codefloe Registry](https://codefloe.com/pat-s/-/packages/container/pat-s/zendrite)
- **Binaries:** [Releases](https://codefloe.com/pat-s/zendrite/releases)

The first public release of this fork is v0.15.3.

## Migrating from Dendrite

If you are upgrading from an existing Dendrite installation, see the [migration guide](https://zendrite.pat-s.me/administration/migration-from-dendrite/) for details on config, API endpoint, and JetStream changes.

## License

Copyright 2017 OpenMarket Ltd  
Copyright 2017 Vector Creations Ltd  
Copyright 2017-2025 New Vector Ltd

This software is dual-licensed by New Vector Ltd (Element):

1. [GNU AGPL v3](https://www.gnu.org/licenses/agpl-3.0.html) (or later); or
2. A paid-for Element Commercial License (terms may vary).
