FROM golang:1.27.4-bookworm AS builder
LABEL authors="Mohsen Dowlati"

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download

COPY . .

RUN go test -count=1 ./...

RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/alarm-engine \
    ./cmd/alarm-engine

FROM alpine:3.22

RUN apk add --no-cache ca-certificates tzdata

RUN addgroup -S alarm && \
    adduser -S -G alarm alarm

WORKDIR /app

COPY --from=builder /out/alarm-engine /app/alarm-engine

USER alarm

EXPOSE 8080/tcp
EXPOSE 5514/udp

ENTRYPOINT ["/app/alarm-engine"]