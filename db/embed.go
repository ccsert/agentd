package db

import "embed"

// MigrationsFS embeds the SQLite WAL schema migrations for zero-dependency startup.
//
//go:embed migrations/*.sql
var MigrationsFS embed.FS
