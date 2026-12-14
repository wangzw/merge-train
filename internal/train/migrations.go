package train

import (
	"embed"
	"io/fs"

	"github.com/vislake/speed/pkg/db"
)

//go:embed migrations
var migrationFiles embed.FS

func migrationsResource() db.Migrations {
	tree, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		panic("train: embedded migrations: " + err.Error())
	}
	return db.Migrations{FS: tree}
}
