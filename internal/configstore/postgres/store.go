package postgres

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_create_rules.sql
var schema string

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, connectionString string) (*Store, error) {
	if connectionString == "" {
		return nil, fmt.Errorf("PostgreSQL connection string is required")
	}
	pool, err := pgxpool.New(ctx, connectionString)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping PostgreSQL: %w", err)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("apply rules schema: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) List(ctx context.Context) ([]config.Rule, error) {
	rows, err := s.pool.Query(ctx, `SELECT rule FROM rate_limit_rules ORDER BY priority DESC, id`)
	if err != nil {
		return nil, fmt.Errorf("list rules: %w", err)
	}
	defer rows.Close()
	var rules []config.Rule
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, fmt.Errorf("scan rule: %w", err)
		}
		var rule config.Rule
		if err := json.Unmarshal(data, &rule); err != nil {
			return nil, fmt.Errorf("decode rule: %w", err)
		}
		rules = append(rules, rule)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate rules: %w", err)
	}
	return rules, nil
}

func (s *Store) Save(ctx context.Context, rule config.Rule) error {
	validated := []config.Rule{rule}
	if err := config.ValidateRules(validated); err != nil {
		return err
	}
	rule = validated[0]
	data, err := json.Marshal(rule)
	if err != nil {
		return fmt.Errorf("encode rule: %w", err)
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO rate_limit_rules (id, name, priority, enabled, rule)
		VALUES ($1, $2, $3, $4, $5::jsonb)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name, priority = EXCLUDED.priority,
			enabled = EXCLUDED.enabled, rule = EXCLUDED.rule, updated_at = NOW()`,
		rule.ID, rule.Name, rule.Priority, rule.Enabled, data)
	if err != nil {
		return fmt.Errorf("save rule: %w", err)
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, id string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM rate_limit_rules WHERE id = $1`, id)
	if err != nil {
		return false, fmt.Errorf("delete rule: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}
