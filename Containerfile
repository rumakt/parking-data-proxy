# musl target: the binary is fully static, so the runtime image needs no libc.
FROM docker.io/library/rust:1.100-alpine3.24 AS build
RUN apk add --no-cache musl-dev ca-certificates
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY src ./src
RUN cargo build --release --locked

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /src/target/release/parking-data-proxy /
USER 65532:65532
EXPOSE 8096
ENTRYPOINT ["/parking-data-proxy"]
