package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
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

	appEnv := strings.ToLower(envOrDefault("APP_ENV", "production"))
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		if appEnv == "local" || appEnv == "development" {
			dsn = "postgres://postgres:postgres@localhost:5432/payment_saga?sslmode=disable"
		} else {
			logger.Error("POSTGRES_DSN environment variable is required outside local/development")
			os.Exit(1)
		}
	}

	topicARN := os.Getenv("SNS_TOPIC_ARN")
	if topicARN == "" {
		logger.Error("SNS_TOPIC_ARN environment variable is required")
		os.Exit(1)
	}
	region := envOrDefault("AWS_REGION", "us-east-1")
	endpointURL := os.Getenv("AWS_ENDPOINT_URL")
	useStaticTestCreds := strings.EqualFold(os.Getenv("AWS_USE_STATIC_TEST_CREDS"), "true")
	pollInterval := time.Duration(envIntOrDefault("POLL_INTERVAL_MS", 500)) * time.Millisecond
	batchSize := envIntOrDefault("BATCH_SIZE", 20)
	healthPort := envOrDefault("HEALTH_PORT", "8081")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		logger.Error("failed to parse PostgreSQL DSN", "errorCode", "db_pool_init_failed", "error", err)
		os.Exit(1)
	}
	poolCfg.MaxConns = 10
	poolCfg.MinConns = 2
	poolCfg.MaxConnLifetime = 30 * time.Minute
	poolCfg.HealthCheckPeriod = 30 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		logger.Error("failed to create PostgreSQL pool", "errorCode", "db_pool_init_failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("failed to ping PostgreSQL on startup", "errorCode", "db_connection_failed", "error", err)
		os.Exit(1)
	}

	healthSrv := startHealthServer(ctx, ":"+healthPort, pool, logger)
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = healthSrv.Shutdown(shutdownCtx)
	}()

	awsCfg, err := loadAWSConfig(ctx, region, useStaticTestCreds)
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

	logger.Info("outbox relay started", "topicArn", topicARN, "pollIntervalMs", pollInterval.Milliseconds(), "batchSize", batchSize, "healthPort", healthPort)
	r.RunLoop(ctx, pollInterval)
}

func startHealthServer(_ context.Context, addr string, pool *pgxpool.Pool, logger *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"healthy","service":"outbox-relay"}`))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(pingCtx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"unready","errorCode":"db_unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready","service":"outbox-relay"}`))
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Warn("health server stopped unexpectedly", "error", err)
		}
	}()
	return srv
}

func loadAWSConfig(ctx context.Context, region string, useStaticTestCreds bool) (aws.Config, error) {
	if useStaticTestCreds {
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
