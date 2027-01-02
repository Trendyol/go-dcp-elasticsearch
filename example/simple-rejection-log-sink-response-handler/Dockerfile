FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder

WORKDIR /project

COPY . .

WORKDIR /project/example/simple-rejection-log-sink-response-handler

RUN go mod download
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o example main.go

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc

WORKDIR /app

RUN apk --no-cache add ca-certificates

COPY --from=builder --chmod=0555 /project/example/simple-rejection-log-sink-response-handler/example ./example
COPY --from=builder --chmod=0444 /project/example/simple-rejection-log-sink-response-handler/config.yml ./config.yml

USER 65532:65532

ENTRYPOINT ["./example"]
