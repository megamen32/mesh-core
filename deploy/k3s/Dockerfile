# Supply trusted, pinned image references. Runtime must contain Python 3 and CA certificates.
ARG BUILD_IMAGE
ARG RUNTIME_IMAGE
FROM ${BUILD_IMAGE} AS builder
WORKDIR /src
COPY . .
RUN cargo build --locked --release --features service --bin mesh-core-service
FROM ${RUNTIME_IMAGE}
COPY --from=builder /src/target/release/mesh-core-service /usr/local/bin/mesh-core-service
COPY deploy/k3s/controller.py /usr/local/bin/meshcompute-controller.py
USER 10001:10001
ENTRYPOINT ["python3", "/usr/local/bin/meshcompute-controller.py"]
