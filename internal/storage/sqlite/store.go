// Package sqlite implements journal repositories using separate read/write handles.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/doug-martin/goqu/v9"
	_ "github.com/doug-martin/goqu/v9/dialect/sqlite3"
	"github.com/pressly/goose/v3"
	"github.com/swarm-deploy/node-journal/internal/journal"
	sqlitemigrations "github.com/swarm-deploy/node-journal/migrations/sqlite"
	_ "modernc.org/sqlite"
)

var dialect = goqu.Dialect("sqlite3")

// Store encapsulates all database access. Its write methods require one coordinator.
type Store struct {
	read  *sql.DB
	write *sql.DB
	path  string
}

func Open(ctx context.Context, path string, writable bool) (*Store, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: abs}
	s := &Store{path: abs}
	if writable {
		// Restrict newly created journals; preserve permissions on existing volumes.
		file, createErr := os.OpenFile(abs, os.O_CREATE|os.O_RDWR, 0600)
		if createErr != nil {
			return nil, createErr
		}
		if createErr = file.Close(); createErr != nil {
			return nil, createErr
		}
		q := url.Values{"_pragma": {"busy_timeout(5000)", "foreign_keys(1)", "synchronous(FULL)"}, "_txlock": {"immediate"}}
		u.RawQuery = q.Encode()
		s.write, err = sql.Open("sqlite", u.String())
		if err != nil {
			return nil, err
		}
		s.write.SetMaxOpenConns(1)
		s.write.SetMaxIdleConns(1)
		if err = s.migrate(ctx); err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	q := url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(5000)", "query_only(1)", "foreign_keys(1)"}}
	u.RawQuery = q.Encode()
	s.read, err = sql.Open("sqlite", u.String())
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	s.read.SetMaxOpenConns(8)
	s.read.SetMaxIdleConns(8)
	version, versionErr := schemaVersion(ctx, s.read)
	if versionErr != nil {
		_ = s.Close()
		return nil, fmt.Errorf("read schema version: %w", versionErr)
	}
	if version != sqlitemigrations.Version {
		_ = s.Close()
		return nil, fmt.Errorf("unsupported schema version %d; initialize with mode=all or write", version)
	}
	return s, nil
}
func (s *Store) migrate(ctx context.Context) error {
	var mode string
	if err := s.write.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		return err
	}
	if mode != "wal" {
		return fmt.Errorf("SQLite WAL mode unavailable")
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, s.write, sqlitemigrations.FS)
	if err != nil {
		return err
	}
	if _, err = provider.Up(ctx); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	version, err := provider.GetDBVersion(ctx)
	if err != nil {
		return fmt.Errorf("read migrated schema version: %w", err)
	}
	if version != sqlitemigrations.Version {
		return fmt.Errorf("unsupported schema version %d", version)
	}
	return nil
}
func schemaVersion(ctx context.Context, db *sql.DB) (int64, error) {
	query, args, err := dialect.From("goose_db_version").
		Select("version_id").
		Where(goqu.Ex{"is_applied": true}).
		Order(goqu.C("id").Desc()).
		Limit(1).
		Prepared(true).
		ToSQL()
	if err != nil {
		return 0, err
	}
	var version int64
	if err = db.QueryRowContext(ctx, query, args...).Scan(&version); err != nil {
		return 0, err
	}
	return version, nil
}
func (s *Store) Close() error {
	var a, b error
	if s.read != nil {
		a = s.read.Close()
	}
	if s.write != nil {
		b = s.write.Close()
	}
	return errors.Join(a, b)
}
func (s *Store) Stats(ctx context.Context) (journal.StorageStats, error) {
	query, args, err := dialect.From("events").Select(goqu.MIN("occurred_at")).Prepared(true).ToSQL()
	if err != nil {
		return journal.StorageStats{}, err
	}
	var oldest sql.NullInt64
	if err = s.read.QueryRowContext(ctx, query, args...).Scan(&oldest); err != nil {
		return journal.StorageStats{}, err
	}
	result := journal.StorageStats{}
	if oldest.Valid {
		result.Oldest = time.Unix(0, oldest.Int64).UTC()
	}
	for _, path := range []string{s.path, s.path + "-wal"} {
		f, e := os.Stat(path)
		if e == nil {
			result.Bytes += f.Size()
		} else if !errors.Is(e, os.ErrNotExist) {
			return result, e
		}
	}
	return result, nil
}
