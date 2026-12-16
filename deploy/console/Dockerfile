FROM rust:1.97-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build -p diavasi --release --bin diavasi --example demo-consumer

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl redis-tools \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/diavasi /usr/local/bin/diavasi
COPY --from=build /src/target/release/examples/demo-consumer /usr/local/bin/demo-consumer
COPY deploy/console/seed.sh /seed.sh
RUN chmod +x /seed.sh
EXPOSE 7700 7710
