// Package migrations applies the connector's embedded PostgreSQL migrations.
package migrations

import (
	"context"
	"embed"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

var ErrIncompleteBaseline = errors.New("incomplete v0.1.0 connector schema, see docs/STORAGE.md#repair-the-baseline")

//go:embed *.sql
var files embed.FS

func Run(ctx context.Context, pool *pgxpool.Pool, direction string) error {
	if direction != "up" && direction != "down" {
		return errors.New("expected migration direction up or down")
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	if direction == "down" {
		_, err = provider.Down(ctx)
	} else {
		_, err = provider.Up(ctx)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "B2401" {
			return ErrIncompleteBaseline
		}
	}
	return err
}
