# Build stage
FROM rust:1-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release

# Run stage (smaller final image)
FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /app/target/release/chatroom_server /usr/local/bin/server
EXPOSE 3500
CMD ["server"]