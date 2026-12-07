# syntax=docker/dockerfile:1
# The `account-node` example server (issue #99) as an image, for the Kubernetes example in
# deploy/kubernetes. Build from the repository root:
#   docker build -f deploy/account-node.Dockerfile -t raftor/account-node:dev .
FROM rust:1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --locked --release -p raftor --bin account-node \
    && cp target/release/account-node /account-node

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
COPY --from=build /account-node /usr/local/bin/account-node
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/account-node"]
