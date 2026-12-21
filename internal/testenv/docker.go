//go:build integration

package testenv

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ory/dockertest/v3"
	"github.com/ory/dockertest/v3/docker"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
)

func Docker(t *testing.T) *dockertest.Pool {
	t.Helper()
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	require.NoError(t, pool.Client.Ping())
	pool.MaxWait = time.Minute
	return pool
}

func Run(t *testing.T, pool *dockertest.Pool, opts *dockertest.RunOptions) *dockertest.Resource {
	t.Helper()
	resource, err := pool.RunWithOptions(opts, func(cfg *docker.HostConfig) {
		cfg.AutoRemove = true
		cfg.RestartPolicy = docker.RestartPolicy{Name: "no"}
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Purge(resource)) })
	return resource
}

func Postgres(t *testing.T, migrations string) *pgxpool.Pool {
	t.Helper()
	pool := Docker(t)
	postgres := Run(t, pool, &dockertest.RunOptions{
		Repository: "postgres", Tag: "17-alpine",
		Env: []string{"POSTGRES_USER=tripgo", "POSTGRES_PASSWORD=tripgo", "POSTGRES_DB=tripgo"},
		PortBindings: map[docker.Port][]docker.PortBinding{
			"5432/tcp": {{HostIP: "127.0.0.1", HostPort: ""}},
		},
	})
	dbURL := fmt.Sprintf("postgres://tripgo:tripgo@%s/tripgo?sslmode=disable", postgres.GetHostPort("5432/tcp"))
	db, err := pgxpool.New(t.Context(), dbURL)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	require.NoError(t, pool.Retry(func() error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		return db.Ping(ctx)
	}))
	migrationsDB, err := sql.Open("pgx", dbURL)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, migrationsDB.Close()) })
	provider, err := goose.NewProvider(goose.DialectPostgres, migrationsDB, os.DirFS(migrations))
	require.NoError(t, err)
	_, err = provider.Up(t.Context())
	require.NoError(t, err)
	return db
}
