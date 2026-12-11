package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	_ "modernc.org/sqlite"
)

const readPoolSize = 4

// Store is the single production persistence layer implementing spi.Store over
// pure-Go SQLite in WAL mode (modernc.org/sqlite + sqlcgen).
type Store struct {
	writeDB, readDB           *sql.DB
	writeQueries, readQueries *sqlcgen.Queries
}

func Open(ctx context.Context, dbPath string) (*Store, error) {
	writeDSN, readDSN, err := databaseDSNs(dbPath)
	if err != nil {
		return nil, err
	}
	writeDB, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, fmt.Errorf("open sqlite writer: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	if err := runMigrations(ctx, writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}

	readDB := writeDB
	if readDSN != "" {
		readDB, err = openReader(ctx, readDSN)
		if err != nil {
			_ = writeDB.Close()
			return nil, err
		}
	}
	return &Store{
		writeDB: writeDB, readDB: readDB,
		writeQueries: sqlcgen.New(writeDB), readQueries: sqlcgen.New(readDB),
	}, nil
}

func databaseDSNs(dbPath string) (writeDSN, readDSN string, err error) {
	if dbPath == ":memory:" {
		return dbPath, "", nil
	}
	path := dbPath
	uri := "file:" + (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath()
	options := make(url.Values)
	if strings.HasPrefix(dbPath, "file:") {
		var query string
		uri, query, _ = strings.Cut(dbPath, "?")
		options, err = url.ParseQuery(query)
		if err != nil {
			return "", "", fmt.Errorf("parse SQLite URI options: %w", err)
		}
		path, err = url.PathUnescape(strings.TrimPrefix(uri, "file:"))
		if err != nil {
			return "", "", fmt.Errorf("parse SQLite URI path: %w", err)
		}
		if options.Get("mode") == "memory" || path == ":memory:" {
			return dbPath, "", nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", "", fmt.Errorf("create state dir: %w", err)
	}

	const busyTimeout = "busy_timeout(5000)"
	options["_pragma"] = append(options["_pragma"], "journal_mode(WAL)", busyTimeout, "synchronous(NORMAL)", "foreign_keys(ON)")
	writeDSN = uri + "?" + options.Encode()
	if path == "" {
		// SQLite gives each connection its own temporary database for an empty path.
		return writeDSN, "", nil
	}
	options.Set("mode", "ro")
	options["_pragma"] = []string{busyTimeout, "query_only(ON)"}
	return writeDSN, uri + "?" + options.Encode(), nil
}

func openReader(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite reader: %w", err)
	}
	db.SetMaxOpenConns(readPoolSize)
	db.SetMaxIdleConns(readPoolSize)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect sqlite reader: %w", err)
	}
	return db, nil
}

func (s *Store) Close() error {
	if s.readDB == s.writeDB {
		return s.writeDB.Close()
	}
	return errors.Join(s.readDB.Close(), s.writeDB.Close())
}
