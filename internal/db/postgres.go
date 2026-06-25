package db

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil { return nil, err }
	cfg.MaxConns = 10
	return pgxpool.NewWithConfig(ctx, cfg)
}
