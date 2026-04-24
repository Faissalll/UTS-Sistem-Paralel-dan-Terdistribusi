# ===============================
# Build stage (compile Rust)
# ===============================
FROM rust:latest AS builder

WORKDIR /app

# Copy semua file project
COPY . .

# Build release (optimized)
RUN cargo build --release

# ===============================
# Runtime stage (lebih ringan)
# ===============================
FROM debian:bookworm-slim

WORKDIR /app

COPY --from=builder /app/target/release/uts-aggregator .

RUN mkdir -p /app/data

EXPOSE 8080

CMD ["./uts-aggregator"]