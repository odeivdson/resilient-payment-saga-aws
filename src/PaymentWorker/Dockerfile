FROM golang:1.25-alpine AS build
WORKDIR /src

COPY src/PaymentWorker/go.mod src/PaymentWorker/go.sum* ./
RUN go mod download

COPY src/PaymentWorker/ .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/payment-worker ./cmd/worker

FROM alpine:3.21
RUN adduser -D -u 10001 appuser
USER appuser
WORKDIR /app
COPY --from=build /out/payment-worker /app/payment-worker
ENTRYPOINT ["/app/payment-worker"]
