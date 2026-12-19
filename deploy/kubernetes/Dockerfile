FROM docker.io/library/rust:1.96.1-slim-trixie AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    host="$(rustc -vV | sed -n 's/^host: //p')" \
 && RUSTFLAGS="-C target-feature=+crt-static" \
    cargo build --release --locked -p rivet-operator --target "$host" \
 && install -D "target/$host/release/rivet-operator" /out/rivet-operator

FROM scratch
COPY --from=build /out/rivet-operator /rivet-operator
USER 65532:65532
ENTRYPOINT ["/rivet-operator"]
