package studyplans

import (
	"context"
	"errors"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

var (
	ErrProjectionStale = errors.New("study catalog projection is stale")
	errFreshnessRead   = errors.New("cannot read study projection checkpoints")
)

type Freshness struct {
	Status     string     `json:"status"`
	CheckedAt  *time.Time `json:"checked_at,omitempty"`
	EntitiesAt *time.Time `json:"entities_synced_at,omitempty"`
	TasksAt    *time.Time `json:"tasks_synced_at,omitempty"`
	ContentAt  *time.Time `json:"content_synced_at,omitempty"`
}

const (
	freshCatalog       = "fresh"
	staleCatalog       = "stale"
	unavailableCatalog = "unavailable"
)

type freshnessQuery interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func freshnessStatement() pg.SelectStatement {
	catalogProjectionState := table.CatalogProjectionState.FromSchema("").AS("e")
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("").AS("t")
	resourceProjectionCheckpoints2 := table.ResourceProjectionCheckpoints.FromSchema("").AS("c")

	return pg.SELECT(
		db.StatementTimestamp(),
		catalogProjectionState.LastSyncedAt,
		resourceProjectionCheckpoints.LastSyncedAt,
		resourceProjectionCheckpoints2.LastSyncedAt,
		pg.AND(
			catalogProjectionState.ActiveGeneration.GT(pg.RawInt("0")),
			pg.NOT(catalogProjectionState.Rebuild),
			catalogProjectionState.ReplayWatermark.IS_NULL(),
			resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0")),
			resourceProjectionCheckpoints2.ActiveGeneration.GT(pg.RawInt("0")),
			pg.NOT(pg.BoolExp(pg.BinaryOperator(resourceProjectionCheckpoints.Progress, pg.RawString("'pending'"), "?"))),
			pg.NOT(pg.BoolExp(pg.BinaryOperator(resourceProjectionCheckpoints.Progress, pg.RawString("'replay_ceiling'"), "?"))),
			pg.NOT(pg.BoolExp(pg.BinaryOperator(resourceProjectionCheckpoints.Progress, pg.RawString("'lagging'"), "?"))),
			pg.NOT(pg.BoolExp(pg.BinaryOperator(resourceProjectionCheckpoints2.Progress, pg.RawString("'pending'"), "?"))),
			pg.NOT(pg.BoolExp(pg.BinaryOperator(resourceProjectionCheckpoints2.Progress, pg.RawString("'lagging'"), "?"))),
		),
	).
		FROM(catalogProjectionState.CROSS_JOIN(resourceProjectionCheckpoints).CROSS_JOIN(resourceProjectionCheckpoints2)).
		WHERE(
			pg.AND(
				catalogProjectionState.Singleton,
				resourceProjectionCheckpoints.Origin.EQ(pg.RawString("'tasks'")),
				resourceProjectionCheckpoints2.Origin.EQ(pg.RawString("'content'")),
			),
		)
}

func readFreshness(ctx context.Context, q freshnessQuery, maxAge time.Duration) (Freshness, error) {
	return scanFreshness(db.QueryRow(ctx, q, freshnessStatement()), maxAge)
}

func scanFreshness(row pgx.Row, maxAge time.Duration) (Freshness, error) {
	value := Freshness{
		Status: staleCatalog,
	}
	var checked time.Time
	var ready bool
	err := row.Scan(&checked, &value.EntitiesAt, &value.TasksAt, &value.ContentAt, &ready)
	if err != nil {
		return Freshness{
			Status: unavailableCatalog,
		}, err
	}
	checked = checked.UTC()
	value.CheckedAt = &checked
	for _, stamp := range []*time.Time{value.EntitiesAt, value.TasksAt, value.ContentAt} {
		if stamp != nil {
			*stamp = stamp.UTC()
		}
		if stamp == nil || stamp.After(checked) || checked.Sub(*stamp) > maxAge {
			ready = false
		}
	}
	if ready {
		value.Status = freshCatalog
	}

	return value, nil
}

func readSourcesWithFreshness(ctx context.Context, tx pgx.Tx, actor, goal string, maxAge time.Duration) (Sources, Freshness, error) {
	batch := &pgx.Batch{}
	db.Queue(batch, sourcesStatement(actor, goal))
	db.Queue(batch, freshnessStatement())
	rows := tx.SendBatch(ctx, batch)
	source, sourceErr := scanSources(rows.QueryRow(), actor)
	value, err := scanFreshness(rows.QueryRow(), maxAge)
	closeErr := rows.Close()
	if sourceErr != nil {
		return Sources{}, Freshness{}, sourceErr
	}
	if closeErr != nil || (err != nil && !errors.Is(err, pgx.ErrNoRows)) {
		return Sources{}, Freshness{}, errors.Join(errFreshnessRead, err, closeErr)
	}

	return source, value, nil
}
