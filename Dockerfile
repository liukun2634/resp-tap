# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder
WORKDIR /src

COPY Cargo.toml ./
COPY crates ./crates

RUN cargo build --release --bin resp-tap

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /src/target/release/resp-tap /usr/local/bin/resp-tap

EXPOSE 6380 9121
ENTRYPOINT ["/usr/local/bin/resp-tap"]
CMD ["proxy", "--listen", "0.0.0.0:6380", "--upstream", "127.0.0.1:6379", "--metrics-listen", "0.0.0.0:9121"]
