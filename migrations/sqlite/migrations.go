// Package sqlite contains independent embedded Goose migration histories.
package sqlite

import (
	"embed"
	"io/fs"
)

// Version is the supported events schema version.
const Version int64 = 2

// MetricsVersion is the supported resource metrics schema version.
const MetricsVersion int64 = 1

//go:embed events/*.sql metrics/*.sql
var files embed.FS

// Events and Metrics each expose exactly one database's migration files.
var (
	Events  = directory("events")
	Metrics = directory("metrics")
)

func directory(name string) fs.FS {
	sub, err := fs.Sub(files, name)
	if err != nil {
		panic(err)
	}
	return sub
}
