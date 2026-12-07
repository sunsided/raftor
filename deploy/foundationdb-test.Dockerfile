# syntax=docker/dockerfile:1
# A Rust toolchain with the FoundationDB client library, to build and test the
# FoundationDB provider (issue #129) with `--cfg raftor_fdb`. `task test:foundationdb`
# builds it from the deploy directory and mounts the repository at /src.
FROM foundationdb/foundationdb:7.3.81@sha256:39bf7144bcef77e5f1a88fce28eec9fb7c70fd7ac895839e2755e0f045972904 AS fdb

FROM rust:1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc
# bindgen needs libclang to generate the client's bindings.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libclang-dev \
    && rm -rf /var/lib/apt/lists/*
COPY --from=fdb /usr/lib/libfdb_c.so /usr/lib/libfdb_c.so
WORKDIR /src
