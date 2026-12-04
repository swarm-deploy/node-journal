// Package sqlite contains embedded Goose migrations for the SQLite journal.
package sqlite

import "embed"

// Version is the latest supported SQLite schema version.
const Version int64 = 1

// FS contains the SQL migrations consumed by Goose at startup.
//
//go:embed *.sql
var FS embed.FS
