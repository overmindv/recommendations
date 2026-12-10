// Package postgres выполняет параметризованные Jet-запросы через pgx.
package postgres

import (
	"context"
	"strings"

	"github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Param сохраняет исходное значение для кодеков pgx, включая массивы и NULL.
func Param(value any) postgres.Expression {
	return postgres.Raw(":value", postgres.RawArgs{":value": value})
}

type Execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

type RowsQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func ExecStmt(ctx context.Context, executor Execer, stmt postgres.Statement) (pgconn.CommandTag, error) {
	query, args := stmt.Sql()

	return executor.Exec(ctx, query, args...)
}

func QueryRow(ctx context.Context, executor RowQuerier, stmt postgres.Statement) pgx.Row {
	query, args := stmt.Sql()

	return executor.QueryRow(ctx, query, args...)
}

func QueryRows(ctx context.Context, executor RowsQuerier, stmt postgres.Statement) (pgx.Rows, error) {
	query, args := stmt.Sql()

	return executor.Query(ctx, query, args...)
}

func Queue(batch *pgx.Batch, stmt postgres.Statement) *pgx.QueuedQuery {
	query, args := stmt.Sql()

	return batch.Queue(query, args...)
}

type materializedCTEs struct {
	postgres.Statement
	names []string
}

// Materialized добавляет явный барьер PostgreSQL для именованных CTE.
// Jet v2.15 умеет сериализовать AS и AS NOT MATERIALIZED, но не AS MATERIALIZED.
func Materialized(stmt postgres.Statement, names ...string) postgres.Statement {
	return materializedCTEs{
		Statement: stmt,
		names:     names,
	}
}

func (m materializedCTEs) Sql() (string, []any) {
	query, args := m.Statement.Sql()
	for _, name := range m.names {
		marker := name + " AS ("
		query = strings.Replace(query, marker, name+" AS MATERIALIZED (", 1)
	}

	return query, args
}

// StatementTimestamp возвращает время начала текущей команды PostgreSQL.
func StatementTimestamp() postgres.TimestampzExpression {
	return postgres.TimestampzExp(postgres.Func("statement_timestamp"))
}

// ClockTimestamp возвращает текущее время PostgreSQL даже внутри команды.
func ClockTimestamp() postgres.TimestampzExpression {
	return postgres.TimestampzExp(postgres.Func("clock_timestamp"))
}

// CopyFrom сохраняет бинарную загрузку pgx и берёт имена из generated-схемы.
func CopyFrom(ctx context.Context, tx pgx.Tx, relation postgres.Table, columns postgres.ColumnList, rows pgx.CopyFromSource) (int64, error) {
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = column.Name()
	}

	return tx.CopyFrom(ctx, pgx.Identifier{relation.TableName()}, names, rows)
}
