FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder

WORKDIR /project

COPY . .

WORKDIR /project/example/simple-rejection-log-sink-response-handler

RUN go mod download
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o example main.go

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

WORKDIR /app

RUN apk --no-cache add ca-certificates

COPY --from=builder --chmod=0555 /project/example/simple-rejection-log-sink-response-handler/example ./example
COPY --from=builder --chmod=0444 /project/example/simple-rejection-log-sink-response-handler/config.yml ./config.yml

USER 65532:65532

ENTRYPOINT ["./example"]
