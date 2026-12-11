package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/odeivdson/resilient-payment-saga-aws/payment-worker/internal/worker"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	dsn := envOrDefault("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/payment_saga?sslmode=disable")
	queueURL := os.Getenv("SQS_QUEUE_URL")
	if queueURL == "" {
		logger.Error("SQS_QUEUE_URL environment variable is required")
		os.Exit(1)
	}
	region := envOrDefault("AWS_REGION", "us-east-1")
	endpointURL := os.Getenv("AWS_ENDPOINT_URL")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		logger.Error("failed to create PostgreSQL pool", "errorCode", "db_pool_init_failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("failed to ping PostgreSQL on startup", "errorCode", "db_connection_failed", "error", err)
		os.Exit(1)
	}

	awsCfg, err := loadAWSConfig(ctx, region, endpointURL)
	if err != nil {
		logger.Error("failed to load AWS config", "error", err)
		os.Exit(1)
	}

	sqsClient := sqs.NewFromConfig(awsCfg, func(o *sqs.Options) {
		if endpointURL != "" {
			o.BaseEndpoint = aws.String(endpointURL)
		}
	})

	w := worker.NewWorker(
		worker.NewSQSQueueClient(sqsClient, queueURL),
		worker.NewPostgresPaymentStore(pool),
		worker.NewSimulatedGateway(),
		logger,
	)

	logger.Info("payment worker started", "queueUrl", queueURL)
	w.RunLoop(ctx)
}

func loadAWSConfig(ctx context.Context, region, endpointURL string) (aws.Config, error) {
	if endpointURL != "" {
		return config.LoadDefaultConfig(ctx,
			config.WithRegion(region),
			config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
		)
	}
	return config.LoadDefaultConfig(ctx, config.WithRegion(region))
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
