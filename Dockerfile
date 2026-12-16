FROM mirror.gcr.io/library/rust:1.100.0-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
# Build dependencies against a dummy main first, so editing src does not
# recompile every dependency layer.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    mkdir src \
    && printf 'fn main() {}\n' > src/main.rs \
    && cargo build --locked --release \
    && rm -rf src target/release/kotatsu-sync target/release/kotatsu-sync.d
COPY src ./src
COPY templates ./templates
# COPY preserves checkout mtimes, which can predate the dummy build above
# and make cargo treat the dummy binary as fresh. `cargo clean -p` drops
# this crate's fingerprint and artifacts so the real sources always
# recompile here; dependency artifacts stay cached. The size assert
# guards against ever shipping the dummy binary again.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo clean -p kotatsu-sync --release \
    && cargo build --locked --release \
    && test "$(stat -c%s target/release/kotatsu-sync)" -gt 5000000

FROM mirror.gcr.io/library/debian:trixie-slim
LABEL org.opencontainers.image.source="https://github.com/theLastOfCats/kotatsu-sync"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /app/target/release/kotatsu-sync /usr/local/bin/kotatsu-sync
RUN install -d -m 0700 -o 65532 -g 65532 /data
USER 65532:65532
ENV BIND_ADDRESS=0.0.0.0 DATABASE_PATH=/data/kotatsu.sqlite
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/kotatsu-sync", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/kotatsu-sync"]
