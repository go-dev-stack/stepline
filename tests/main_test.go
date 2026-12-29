package tests_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

const (
	redisImage   = "redis:7-alpine"
	redisAddrEnv = "STEPLINE_TEST_REDIS_ADDR"
)

func TestMain(m *testing.M) {
	code, err := runWithRedis(context.Background(), m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	os.Exit(code)
}

func runWithRedis(ctx context.Context, m *testing.M) (int, error) {
	container, err := tcredis.Run(ctx, redisImage)
	defer func() {
		if terminateErr := testcontainers.TerminateContainer(container); terminateErr != nil {
			fmt.Fprintln(os.Stderr, "terminate redis container:", terminateErr)
		}
	}()

	if err != nil {
		return 0, fmt.Errorf("start redis container: %w", err)
	}

	addr, err := container.Endpoint(ctx, "")
	if err != nil {
		return 0, fmt.Errorf("redis container address: %w", err)
	}

	err = os.Setenv(redisAddrEnv, addr)
	if err != nil {
		return 0, fmt.Errorf("set %s: %w", redisAddrEnv, err)
	}

	return m.Run(), nil
}
