package database

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/golang-migrate/migrate/v4"
	chmigrate "github.com/golang-migrate/migrate/v4/database/clickhouse"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

type ClickhouseDef struct {
	MigrationFS embed.FS
}

func (d ClickhouseDef) DatabaseType() DatabaseType {
	return DatabaseTypeClickhouse
}

func (d ClickhouseDef) dbDefinition() {}

type Clickhouse[C any] interface {
	Database[ClickhouseConnection, ClickhouseDef, C]
	Definition() ClickhouseDef
}

type ClickhouseConnectionConfig struct {
	Host     string
	Port     int
	User     string
	Password string
}

type ClickhouseConnection struct {
	conn    driver.Conn
	options *clickhouse.Options
}

func NewClickhouseClient(cfg ClickhouseConnectionConfig, dbName string) (ClickhouseConnection, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := ensureDBExists(ctx, cfg, dbName); err != nil {
		return ClickhouseConnection{}, fmt.Errorf("failed to ensure database exists: %w", err)
	}

	options := &clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)},
		Auth: clickhouse.Auth{
			Database: dbName,
			Username: cfg.User,
			Password: cfg.Password,
		},
	}

	conn, err := clickhouse.Open(options)
	if err != nil {
		return ClickhouseConnection{}, fmt.Errorf("failed to connect to clickhouse: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		return ClickhouseConnection{}, fmt.Errorf("failed to ping clickhouse: %w", err)
	}

	return ClickhouseConnection{conn: conn, options: options}, nil
}

func (c ClickhouseConnection) Connection() driver.Conn {
	return c.conn
}

func (c ClickhouseConnection) DatabaseType() DatabaseType {
	return DatabaseTypeClickhouse
}

func (c ClickhouseConnection) dbConnection() any {
	return c.conn
}

// ensureDBExists connects to the default database and creates the database if it doesn't exist.
func ensureDBExists(ctx context.Context, cfg ClickhouseConnectionConfig, dbName string) error {
	options := &clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)},
		Auth: clickhouse.Auth{
			Username: cfg.User,
			Password: cfg.Password,
		},
	}

	conn, err := clickhouse.Open(options)
	if err != nil {
		return fmt.Errorf("failed to connect to clickhouse: %w", err)
	}

	if err := conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", dbName)); err != nil {
		return fmt.Errorf("failed to create database: %w", err)
	}
	return nil
}

func (c ClickhouseConnection) Migrate(ctx context.Context, def ClickhouseDef) error {
	d, err := iofs.New(def.MigrationFS, "migrations")
	if err != nil {
		return fmt.Errorf("failed to open Clickhouse migrations iofs: %w", err)
	}

	db := clickhouse.OpenDB(c.options)
	defer db.Close()

	driver, err := chmigrate.WithInstance(db, &chmigrate.Config{MultiStatementEnabled: true})
	if err != nil {
		return fmt.Errorf("failed to open Clickhouse migration: %w", err)
	}

	m, err := migrate.NewWithInstance(
		"iofs", d,
		"clickhouse", driver)
	if err != nil {
		return fmt.Errorf("failed to create Clickhouse migrate instance: %w", err)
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
