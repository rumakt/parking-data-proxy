FROM docker.io/lukemathwalker/cargo-chef:0.1.78-rust-1.100-trixie AS chef
WORKDIR /src

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /src/recipe.json .
# Dependencies only: this layer stays cached until Cargo.toml/Cargo.lock change.
RUN cargo chef cook --release --locked --recipe-path recipe.json
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# glibc + CA certificates + nonroot user (65532), no shell or package manager.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /src/target/release/parking-data-proxy /usr/local/bin/
EXPOSE 8096
ENTRYPOINT ["/usr/local/bin/parking-data-proxy"]
