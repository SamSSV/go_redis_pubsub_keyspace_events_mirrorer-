package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	redis "github.com/redis/go-redis/v9"
)

var (
	BASIC_TIER_REDIS_HOST    = mustEnvVar("BTIER_REDIS_HOST", "")
	BASIC_TIER_REDIS_DB      = mustAtoi(mustEnvVar("BTIER_REDIS_DB", "0"))
	STANDARD_TIER_REDIS_HOST = mustEnvVar("STIER_REDIS_HOST", "")
	STANDARD_TIER_REDIS_DB   = mustAtoi(mustEnvVar("STIER_REDIS_DB", "0"))
	BATCH_SIZE               = mustAtoi(mustEnvVar("BATCH_SIZE", "50"))
	BATCH_TIMEOUT            = time.Duration(mustAtoi(mustEnvVar("BATCH_TIMEOUT", "5"))) * time.Second
	PROCESS_BATCH_TIMEOUT    = time.Duration(mustAtoi(mustEnvVar("PROCESS_BATCH_TIMEOUT", "60"))) * time.Second
	IDLE_TIMEOUT             = time.Duration(mustAtoi(mustEnvVar("IDLE_TIMEOUT", "30"))) * time.Minute
	KEY_TTL                  = time.Duration(mustAtoi(mustEnvVar("KEY_TTL", "24"))) * time.Hour // set 0 to disable Expiration
	LOG_IDLE_ATTEMPTS        = mustAtoi(mustEnvVar("LOG_IDLE_ATTEMPTS", "12"))
	LOG_LEVEL                = mustEnvVar("LOG_LEVEL", "info")
	WORKER_COUNT             = mustAtoi(mustEnvVar("WORKER_COUNT", "1"))
)

func main() {

	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: setLogLevel(LOG_LEVEL)})
	logger := slog.New(handler)
	slog.SetDefault(logger)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	collector_redis_b_client := newRedisClient(ctx, redis.Options{
		Addr:         fmt.Sprintf("%s:6379", BASIC_TIER_REDIS_HOST),
		DB:           BASIC_TIER_REDIS_DB,
		PoolSize:     1,
		MinIdleConns: 1,
		// ReadBufferSize: 64,
		ReadTimeout: 0,
		DialTimeout: 30 * time.Second,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			netDialer := &net.Dialer{
				Timeout: 5 * time.Second,
				// KeepAlive: -1,
				KeepAlive: 35 * time.Minute,
			}
			return netDialer.DialContext(ctx, network, addr)
		},
	})
	slog.Info(fmt.Sprintf("Successfully connected as collector to Basic Tier Redis at %s", BASIC_TIER_REDIS_HOST))

	processor_redis_b_client := newRedisClient(ctx, redis.Options{
		Addr:           fmt.Sprintf("%s:6379", BASIC_TIER_REDIS_HOST),
		DB:             BASIC_TIER_REDIS_DB,
		PoolSize:       WORKER_COUNT,
		MinIdleConns:   WORKER_COUNT,
		ReadBufferSize: 64,
		ReadTimeout:    -1,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			netDialer := &net.Dialer{
				Timeout: 5 * time.Second,
				// KeepAlive: -1,
				KeepAlive: 35 * time.Minute,
			}
			return netDialer.DialContext(ctx, network, addr)
		},
	})
	slog.Info(fmt.Sprintf("Successfully connected as processor to Basic Tier Redis at %s", BASIC_TIER_REDIS_HOST))

	processor_redis_s_client := newRedisClient(ctx, redis.Options{
		Addr:         fmt.Sprintf("%s:6379", STANDARD_TIER_REDIS_HOST),
		DB:           STANDARD_TIER_REDIS_DB,
		PoolSize:     WORKER_COUNT,
		MinIdleConns: WORKER_COUNT,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			netDialer := &net.Dialer{
				Timeout: 5 * time.Second,
				// KeepAlive: -1,
				KeepAlive: 35 * time.Minute,
			}
			return netDialer.DialContext(ctx, network, addr)
		},
	})
	slog.Info(fmt.Sprintf("Successfully connected processor to Standard Tier Redis at %s", STANDARD_TIER_REDIS_HOST))

	batchChan := make(chan []*redis.Message, WORKER_COUNT)
	idleChan := make(chan bool, 1)

	var wg sync.WaitGroup
	slog.Info(fmt.Sprintf("Starting %d workers", WORKER_COUNT))
	for i := 0; i < WORKER_COUNT; i++ {
		wg.Add(1)
		go worker(&wg, i, batchChan, processor_redis_b_client, processor_redis_s_client)
	}

	go collectMessages(ctx, collector_redis_b_client, batchChan, idleChan)

	slog.Info("Application started. Waiting for shutdown signal...")

	select {
	case <-ctx.Done():
		slog.Info("Shutdown signal received. Draining messages and closing workers...")
	case <-idleChan:
		slog.Info("Idle timeout reached. Draining messages and closing workers...")
		cancel()
	}

	wg.Wait()

	slog.Info("All workers have finished. Shutdown complete.")
}

func newRedisClient(ctx context.Context, opts redis.Options) *redis.Client {
	client := redis.NewClient(&opts)
	if err := client.Ping(ctx).Err(); err != nil {
		slog.Error(fmt.Sprintf("Failed to connect to Redis at %s: %v", opts.Addr, err))
	}
	return client
}

func worker(wg *sync.WaitGroup, id int, batchChan <-chan []*redis.Message, btierClient, stierClient *redis.Client) {
	defer wg.Done()
	slog.Info(fmt.Sprintf("Worker %d started", id))
	for batch := range batchChan {
		if len(batch) == 0 {
			continue
		}
		slog.Debug(fmt.Sprintf("Worker %d: Processing batch of %d messages", id, len(batch)))
		processBatch(batch, btierClient, stierClient)
	}
	slog.Info(fmt.Sprintf("Worker %d finished", id))
}

func collectMessages(ctx context.Context, client *redis.Client, batchChan chan<- []*redis.Message, idleChan chan<- bool) {
	defer close(batchChan)
	keyspaceChan := "__keyspace@*__:*"
	pubsub := client.PSubscribe(ctx, keyspaceChan)
	defer pubsub.Close()

	ch := pubsub.Channel()
	slog.Info(fmt.Sprintf("Listening for events on pattern: %s", keyspaceChan))

	messages_buf := make([]*redis.Message, 0, BATCH_SIZE)
	ticker := time.NewTicker(BATCH_TIMEOUT)
	defer ticker.Stop()

	idleTimer := time.NewTimer(IDLE_TIMEOUT)
	defer idleTimer.Stop()

	var idle_ticks = 0

	for {
		select {
		case msg := <-ch:
			idle_ticks = 0
			if !idleTimer.Stop() {
				select {
				case <-idleTimer.C:
				default:
				}
			}
			idleTimer.Reset(IDLE_TIMEOUT)

			if msg != nil {
				messages_buf = append(messages_buf, msg)
				slog.Debug(fmt.Sprintf("Got Channel: %v\tPayload: %v\n", msg.Channel, msg.Payload))
				if len(messages_buf) >= BATCH_SIZE {
					slog.Debug(fmt.Sprintf("Batch capacity reached. Sending %d messages.", len(messages_buf)))
					sendBatch(messages_buf, batchChan)
					messages_buf = make([]*redis.Message, 0, BATCH_SIZE)
				}
			}
		case <-ticker.C:
			if len(messages_buf) > 0 {
				idle_ticks = 0
				slog.Debug(fmt.Sprintf("Batch timeout reached. Sending %d messages.", len(messages_buf)))
				sendBatch(messages_buf, batchChan)
				messages_buf = make([]*redis.Message, 0, BATCH_SIZE)
			} else {
				idle_ticks++
				if idle_ticks >= LOG_IDLE_ATTEMPTS {
					slog.Info(fmt.Sprintf("No messages were consumed from btier redis pubsub last %v", (time.Duration(idle_ticks) * BATCH_TIMEOUT).String()))
					idle_ticks = 0
				}
			}
		case <-idleTimer.C:
			slog.Info("Idle timeout reached. Shutting down.")
			idleChan <- true
			return
		case <-ctx.Done():
			if len(messages_buf) > 0 {
				slog.Info(fmt.Sprintf("Context done. Sending final batch of %d messages.", len(messages_buf)))
				sendBatch(messages_buf, batchChan)
			}
			slog.Info("Message collector shutting down.")
			return
		}
	}
}

func sendBatch(messages []*redis.Message, batchChan chan<- []*redis.Message) {
	batchCopy := make([]*redis.Message, len(messages))
	copy(batchCopy, messages)
	batchChan <- batchCopy
}

func processBatch(batch []*redis.Message, btierClient, stierClient *redis.Client) {
	processCtx, cancel := context.WithTimeout(context.Background(), PROCESS_BATCH_TIMEOUT)
	defer cancel()

	batch_keys := make([]string, 0, len(batch))
	for _, msg := range batch {
		// Example channel:  __keyspace@0__:key
		key := strings.SplitN(msg.Channel, ":", 2)[1]
		event := msg.Payload

		if event == "set" {
			batch_keys = append(batch_keys, key)
		}
		if event == "hset" {
			slog.Debug(fmt.Sprintf("event: %v\n", event))
			batch_keys = append(batch_keys, key)
		}
	}

	if len(batch_keys) == 0 {
		return
	}

	vals, err := btierClient.MGet(processCtx, batch_keys...).Result()
	if err != nil {
		slog.Error(fmt.Sprintf("Failed to MGet keys from basic tier: %v", err))
		return
	}
	slog.Debug(fmt.Sprintf("Successfully MGet %d values from basic tier.", len(vals)))

	pipe := stierClient.Pipeline()
	keysSet := 0
	for i, val := range vals {
		if val == nil {
			slog.Warn(fmt.Sprintf("Value for key '%s' was nil, skipping.", batch_keys[i]))
		} else {
			pipe.Set(processCtx, batch_keys[i], val, KEY_TTL)
			keysSet++
		}
	}

	if keysSet == 0 {
		return
	}
	if _, err := pipe.Exec(processCtx); err != nil {
		slog.Error(fmt.Sprintf("Failed to execute pipeline on standard tier: %v", err))
	} else {
		slog.Debug(fmt.Sprintf("Successfully set %d keys in standard tier.", keysSet))
	}
}

func mustEnvVar(key, def string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return def
}

func mustAtoi(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		slog.Error(fmt.Sprintf("Could not parse string '%s' to integer: %v", s, err))
		os.Exit(1)
	}
	return n
}

func setLogLevel(level string) slog.Level {
	var log_level slog.Level
	switch strings.ToLower(level) {
	case "debug":
		log_level = slog.LevelDebug
	case "info", "":
		log_level = slog.LevelInfo
	case "warn", "warning":
		log_level = slog.LevelWarn
	case "error":
		log_level = slog.LevelError
	default:
		log_level = slog.LevelInfo
	}
	return log_level
}
