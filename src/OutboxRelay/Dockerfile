FROM golang:1.25-alpine AS build
WORKDIR /src

COPY src/OutboxRelay/go.mod src/OutboxRelay/go.sum* ./
RUN go mod download

COPY src/OutboxRelay/ .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/outbox-relay ./cmd/relay

FROM alpine:3.21
RUN adduser -D -u 10001 appuser
USER appuser
WORKDIR /app
COPY --from=build /out/outbox-relay /app/outbox-relay
ENTRYPOINT ["/app/outbox-relay"]
