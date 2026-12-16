# Copyright 2026 GooseFlow Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

ARG SOURCE_DATE_EPOCH=0
ARG RUST_IMAGE=rust:1.100.1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc
ARG RUNTIME_IMAGE=debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

FROM ${RUST_IMAGE} AS builder
ARG SOURCE_DATE_EPOCH
ENV SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH} \
    CARGO_INCREMENTAL=0

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY support ./support

RUN cargo build --locked --release -p gooseflow-cli && \
    strip /src/target/release/gooseflow

FROM ${RUNTIME_IMAGE} AS runtime
ARG SOURCE_DATE_EPOCH
ENV SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH}

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin gooseflow && \
    mkdir -p /warehouse /etc/ssl/certs /usr/share/doc/gooseflow && \
    chown gooseflow:gooseflow /warehouse

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /src/target/release/gooseflow /usr/local/bin/gooseflow
COPY LICENSE /usr/share/doc/gooseflow/LICENSE

USER gooseflow
WORKDIR /warehouse

ENTRYPOINT ["/usr/local/bin/gooseflow"]
CMD ["--help"]
