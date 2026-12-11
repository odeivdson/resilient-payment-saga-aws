package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/odeivdson/resilient-payment-saga-aws/outbox-relay/internal/relay"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	dsn := envOrDefault("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/payment_saga?sslmode=disable")
	topicARN := os.Getenv("SNS_TOPIC_ARN")
	if topicARN == "" {
		logger.Error("SNS_TOPIC_ARN environment variable is required")
		os.Exit(1)
	}
	region := envOrDefault("AWS_REGION", "us-east-1")
	endpointURL := os.Getenv("AWS_ENDPOINT_URL")
	pollInterval := time.Duration(envIntOrDefault("POLL_INTERVAL_MS", 500)) * time.Millisecond
	batchSize := envIntOrDefault("BATCH_SIZE", 20)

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

	snsClient := sns.NewFromConfig(awsCfg, func(o *sns.Options) {
		if endpointURL != "" {
			o.BaseEndpoint = aws.String(endpointURL)
		}
	})

	r := relay.NewRelay(
		relay.NewPostgresStore(pool),
		relay.NewSNSPublisher(snsClient, topicARN),
		logger,
		batchSize,
	)

	logger.Info("outbox relay started", "topicArn", topicARN, "pollIntervalMs", pollInterval.Milliseconds(), "batchSize", batchSize)
	r.RunLoop(ctx, pollInterval)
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

func envIntOrDefault(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			return parsed
		}
	}
	return fallback
}
