// Команда jetdb подготавливает локальную базу Compose для генератора.
package main

import (
	"context"
	"database/sql"
	"log"
	"os"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// Адрес соответствует compose.jet.yaml; JET_DATABASE_DSN используется только для чтения.
const fixtureDSN = "postgres://recommendations_jet_test@127.0.0.1:55438/recommendations_jet_test?sslmode=disable"

func main() {
	db, err := sql.Open("pgx", fixtureDSN)
	if err != nil {
		log.Fatal("open local Jet database")
	}
	defer func() { _ = db.Close() }()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := provider.Up(context.Background()); err != nil {
		log.Fatal(err)
	}
}
