# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=0.1.0
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w -X main.Version=${VERSION}" \
    -o /out/vllm-queue-scaler ./cmd/vllm-queue-scaler

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/vllm-queue-scaler /vllm-queue-scaler

USER nonroot:nonroot
EXPOSE 8080

ENTRYPOINT ["/vllm-queue-scaler"]
CMD ["--serve", "--config", "/etc/vllm-queue-scaler/policy.json", "--listen", ":8080"]
