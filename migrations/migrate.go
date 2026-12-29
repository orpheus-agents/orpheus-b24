package migrations

import (
	"context"
	_ "embed"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed 001.sql
var schema string

func Up(ctx context.Context, p *pgxpool.Pool) error {
	_, err := p.Exec(ctx, schema)
	return err
}
