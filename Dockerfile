# syntax=docker/dockerfile:1

FROM golang:1.25-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/flux123 ./cmd/flux123

FROM alpine:latest

RUN apk add --no-cache ca-certificates tzdata \
    && adduser -S -u 10001 -H appuser \
    && mkdir -p /data \
    && chown appuser:nogroup /data

ENV DATA_DIR=/data \
    HOST=0.0.0.0 \
    PORT=8080

COPY --from=builder /out/flux123 /usr/local/bin/flux123

USER appuser
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=60s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1

CMD ["/usr/local/bin/flux123"]
