package obziv

import (
	"context"
	"database/sql"
)

// TracedDB wraps a standard *sql.DB so QueryContext, QueryRowContext, and ExecContext
// automatically emit Obziv "db" spans correlated to the active HTTP/Job trace context.
type TracedDB struct {
	*sql.DB
	DBSystem string
}

// WrapSQLDB wraps a standard library *sql.DB (PostgreSQL, MySQL, SQLite, SQL Server).
func WrapSQLDB(db *sql.DB, dbSystem string) *TracedDB {
	if dbSystem == "" {
		dbSystem = "sql"
	}
	return &TracedDB{DB: db, DBSystem: dbSystem}
}

func (t *TracedDB) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	var rows *sql.Rows
	err := TraceDBQuery(ctx, t.DBSystem, query, func(childCtx context.Context) error {
		var qErr error
		rows, qErr = t.DB.QueryContext(childCtx, query, args...)
		return qErr
	})
	return rows, err
}

func (t *TracedDB) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	var res sql.Result
	err := TraceDBQuery(ctx, t.DBSystem, query, func(childCtx context.Context) error {
		var eErr error
		res, eErr = t.DB.ExecContext(childCtx, query, args...)
		return eErr
	})
	return res, err
}

func (t *TracedDB) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	var row *sql.Row
	_ = TraceDBQuery(ctx, t.DBSystem, query, func(childCtx context.Context) error {
		row = t.DB.QueryRowContext(childCtx, query, args...)
		if row != nil {
			return row.Err()
		}
		return nil
	})
	return row
}
