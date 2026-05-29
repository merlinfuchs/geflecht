package database

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"log/slog"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

type PostgresDef struct {
	MigrationFS embed.FS
}

func (d PostgresDef) DatabaseType() DatabaseType {
	return DatabaseTypePostgres
}

func (d PostgresDef) dbDefinition() {}

type Postgres[C any] interface {
	Database[PostgresConnection, PostgresDef, C]
	Definition() PostgresDef
}

type PostgresConnection struct {
	pool *pgxpool.Pool
}

func NewPostgresClient(connString string, schema string) (PostgresConnection, error) {
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return PostgresConnection{}, err
	}

	cfg.ConnConfig.RuntimeParams["search_path"] = schema

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return PostgresConnection{}, err
	}

	_, err = pool.Exec(context.Background(), fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s;", schema))
	if err != nil {
		return PostgresConnection{}, err
	}

	return PostgresConnection{pool: pool}, nil
}

func (c PostgresConnection) DatabaseType() DatabaseType {
	return DatabaseTypePostgres
}

func (c PostgresConnection) Connection() *pgxpool.Pool {
	return c.pool
}

func (c PostgresConnection) dbConnection() any {
	return c.pool
}

func (c PostgresConnection) Migrate(ctx context.Context, def PostgresDef) error {
	d, err := iofs.New(def.MigrationFS, "migrations")
	if err != nil {
		return fmt.Errorf("failed to open Postgres migrations iofs: %w", err)
	}

	db := stdlib.OpenDBFromPool(c.pool)
	driver, err := postgres.WithInstance(db, &postgres.Config{})
	if err != nil {
		return fmt.Errorf("failed to open postgres migration: %w", err)
	}

	m, err := migrate.NewWithInstance(
		"iofs", d,
		"postgres", driver)
	if err != nil {
		return fmt.Errorf("failed to create Postgres migrate instance: %w", err)
	}

	defer func() {
		err1, err2 := m.Close()
		if err1 != nil || err2 != nil {
			slog.ErrorContext(ctx, "failed to close postgres migration", "error", fmt.Errorf("source close error: %v, driver close error: %v", err1, err2))
		}
	}()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("failed to migrate up: %w", err)
	}

	return nil
}
