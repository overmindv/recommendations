package catalog

import (
	"context"
	"encoding/json"
	"errors"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
)

type State struct {
	Revision          int64
	ActiveGeneration  int64
	Through           int64
	ReplayWatermark   *int64
	PendingGeneration int64
	PendingWatermark  int64
	PendingCursor     string
	PendingRows       int64
	Rebuild           bool
	RejectedWatermark int64
}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
	}
}

func scanState(row pgx.Row) (State, error) {
	var st State
	err := row.Scan(&st.Revision, &st.ActiveGeneration, &st.Through, &st.ReplayWatermark, &st.PendingGeneration,
		&st.PendingWatermark, &st.PendingCursor, &st.PendingRows, &st.Rebuild, &st.RejectedWatermark)

	return st, err
}

func stateStatement() pg.SelectStatement {
	catalogProjectionState := table.CatalogProjectionState.FromSchema("")

	return pg.SELECT(
		catalogProjectionState.Revision,
		catalogProjectionState.ActiveGeneration,
		catalogProjectionState.AppliedThrough,
		catalogProjectionState.ReplayWatermark,
		catalogProjectionState.PendingGeneration,
		catalogProjectionState.PendingWatermark,
		catalogProjectionState.PendingCursor,
		catalogProjectionState.PendingRows,
		catalogProjectionState.Rebuild,
		catalogProjectionState.RejectedWatermark,
	).
		FROM(catalogProjectionState).
		WHERE(catalogProjectionState.Singleton)
}

func (s *Store) State(ctx context.Context) (State, error) {
	return scanState(db.QueryRow(ctx, s.pool, stateStatement()))
}

func saveState(ctx context.Context, tx pgx.Tx, previous, st State) error {
	for _, generation := range []int64{previous.ActiveGeneration, previous.PendingGeneration} {
		if generation != 0 && generation != st.ActiveGeneration && generation != st.PendingGeneration {
			catalogProjectionRetired := table.CatalogProjectionRetired.FromSchema("")
			stmt := catalogProjectionRetired.INSERT(catalogProjectionRetired.Generation).VALUES(generation)
			if _, err := db.ExecStmt(ctx, tx, stmt); err != nil {
				return err
			}
		}
	}
	catalogProjectionState := table.CatalogProjectionState.FromSchema("")
	stmt2 := catalogProjectionState.UPDATE(
		catalogProjectionState.Revision,
		catalogProjectionState.ActiveGeneration,
		catalogProjectionState.AppliedThrough,
		catalogProjectionState.ReplayWatermark,
		catalogProjectionState.PendingGeneration,
		catalogProjectionState.PendingWatermark,
		catalogProjectionState.PendingCursor,
		catalogProjectionState.PendingRows,
		catalogProjectionState.Rebuild,
		catalogProjectionState.RejectedWatermark,
		catalogProjectionState.LastSyncedAt,
	).
		SET(
			catalogProjectionState.Revision.ADD(pg.RawInt("1")),
			db.Param(st.ActiveGeneration),
			db.Param(st.Through),
			db.Param(st.ReplayWatermark),
			db.Param(st.PendingGeneration),
			db.Param(st.PendingWatermark),
			db.Param(st.PendingCursor),
			db.Param(st.PendingRows),
			db.Param(st.Rebuild),
			db.Param(st.RejectedWatermark),
			pg.CASE().
				WHEN(catalogProjectionState.ActiveGeneration.EQ(pg.IntExp(db.Param(st.ActiveGeneration)))).
				THEN(catalogProjectionState.LastSyncedAt),
		).
		WHERE(catalogProjectionState.Singleton)
	_, err := db.ExecStmt(ctx, tx, stmt2)

	return err
}

func (st *State) clearPending() {
	st.PendingGeneration, st.PendingWatermark, st.PendingRows = 0, 0, 0
	st.PendingCursor = ""
}

type applyPage func(pgx.Tx, *State) (bool, error)

func (s *Store) apply(ctx context.Context, expected State, phase string, apply applyPage) (bool, error) {
	var progress bool
	var rejectedPage *rejected
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		st, err := scanState(db.QueryRow(ctx, tx, stateStatement().FOR(pg.UPDATE())))
		if err != nil {
			return err
		}
		if st.Revision != expected.Revision {
			return ErrConcurrent
		}
		next := st
		// Savepoint отделяет откат страницы от записи причины отказа.
		err = pgx.BeginFunc(ctx, tx, func(pageTx pgx.Tx) error {
			var pageErr error
			progress, pageErr = apply(pageTx, &next)

			return pageErr
		})
		if errors.As(err, &rejectedPage) {
			catalogProjectionQuarantine := table.CatalogProjectionQuarantine.FromSchema("")
			stmt2 := catalogProjectionQuarantine.INSERT(
				catalogProjectionQuarantine.Phase,
				catalogProjectionQuarantine.Revision,
				catalogProjectionQuarantine.EventID,
				catalogProjectionQuarantine.Reason,
			).
				VALUES(
					phase,
					rejectedPage.revision,
					pg.CAST(pg.NULLIF(db.Param(rejectedPage.eventID), pg.RawString("''"))).AS_UUID(),
					rejectedPage.reason,
				)
			_, err = db.ExecStmt(ctx, tx, stmt2)
			if err != nil {
				return err
			}
			next = st
			next.Rebuild = true
			next.ReplayWatermark = nil
			next.clearPending()
			floor := rejectedPage.revision
			if phase == "replay" {
				floor--
			}
			next.RejectedWatermark = max(st.RejectedWatermark, floor)

			return saveState(ctx, tx, st, next)
		}
		if err != nil || !progress {
			return err
		}

		return saveState(ctx, tx, st, next)
	})
	if err != nil {
		return false, err
	}
	if rejectedPage != nil {
		return false, rejectedPage
	}

	return progress, nil
}

func recordStatement(generation int64, row Row, replay bool) (pg.Statement, error) {
	r := row.Record
	if r.Kind == kindPrerequisite {
		edges := table.CatalogProjectedPrerequisites.FromSchema("")
		stmt := edges.INSERT(edges.Generation, edges.TopicID, edges.PrerequisiteID, edges.Revision, edges.Tombstone).
			VALUES(generation, r.TopicID, r.PrerequisiteID, row.Revision, r.Tombstone).
			ON_CONFLICT(edges.Generation, edges.TopicID, edges.PrerequisiteID).
			DO_UPDATE(pg.SET(edges.Revision.SET(edges.EXCLUDED.Revision), edges.Tombstone.SET(edges.EXCLUDED.Tombstone)).
				WHERE(pg.Bool(replay).AND(edges.Revision.LT(edges.EXCLUDED.Revision))))

		return stmt, nil
	}
	var metadata []byte
	if r.Topic != nil {
		var err error
		metadata, err = json.Marshal(r.Topic)
		if err != nil {
			return nil, err
		}
	}
	topics := table.CatalogProjectedTopics.FromSchema("")
	stmt := topics.INSERT(topics.Generation, topics.TopicID, topics.Revision, topics.Tombstone, topics.Metadata).
		VALUES(generation, r.TopicID, row.Revision, r.Tombstone, metadata).
		ON_CONFLICT(topics.Generation, topics.TopicID).
		DO_UPDATE(pg.SET(
			topics.Revision.SET(topics.EXCLUDED.Revision),
			topics.Tombstone.SET(topics.EXCLUDED.Tombstone),
			topics.Metadata.SET(topics.EXCLUDED.Metadata),
		).WHERE(pg.Bool(replay).AND(topics.Revision.LT(topics.EXCLUDED.Revision))))

	return stmt, nil
}

func (s *Store) Topic(ctx context.Context, id string) (Topic, error) {
	if !planner.ValidID(id) {
		return Topic{}, ErrNotFound
	}
	var generation int64
	var topic *Topic
	catalogProjectionState := table.CatalogProjectionState.FromSchema("").AS("s")
	catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("").AS("t")
	stmt := pg.SELECT(catalogProjectionState.ActiveGeneration, catalogProjectedTopics.Metadata).
		FROM(
			catalogProjectionState.LEFT_JOIN(
				catalogProjectedTopics,
				pg.AND(
					catalogProjectedTopics.Generation.EQ(catalogProjectionState.ActiveGeneration),
					catalogProjectedTopics.TopicID.EQ(pg.StringExp(db.Param(id))),
					pg.NOT(catalogProjectedTopics.Tombstone),
				),
			),
		).
		WHERE(catalogProjectionState.Singleton)
	err := db.QueryRow(ctx, s.pool, stmt).Scan(&generation, &topic)
	if err != nil {
		return Topic{}, err
	}
	if generation == 0 {
		return Topic{}, ErrNotReady
	}
	if topic == nil {
		return Topic{}, ErrNotFound
	}

	return *topic, nil
}

const zeroUUID = "00000000-0000-0000-0000-000000000000"

func (s *Store) Prerequisites(ctx context.Context, id, after string, limit int) ([]string, error) {
	if !planner.ValidID(id) || (after != "" && !planner.ValidID(after)) || limit < 1 || limit > PageLimit {
		return nil, ErrNotFound
	}
	if after == "" {
		after = zeroUUID
	}
	catalogProjectionState := table.CatalogProjectionState.FromSchema("").AS("s")
	catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("").AS("t")
	catalogProjectedPrerequisites := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
	catalogProjectedTopics2 := table.CatalogProjectedTopics.FromSchema("").AS("p")
	e := pg.LATERAL(
		pg.SELECT(catalogProjectedPrerequisites.PrerequisiteID.AS("prerequisite_id")).
			FROM(
				catalogProjectedPrerequisites.INNER_JOIN(
					catalogProjectedTopics2,
					pg.AND(
						catalogProjectedTopics2.Generation.EQ(catalogProjectedPrerequisites.Generation),
						catalogProjectedTopics2.TopicID.EQ(catalogProjectedPrerequisites.PrerequisiteID),
					),
				),
			).
			WHERE(
				pg.AND(
					catalogProjectedPrerequisites.Generation.EQ(catalogProjectedTopics.Generation),
					catalogProjectedPrerequisites.TopicID.EQ(catalogProjectedTopics.TopicID),
					catalogProjectedPrerequisites.PrerequisiteID.GT(pg.StringExp(db.Param(after))),
					pg.NOT(catalogProjectedPrerequisites.Tombstone.OR(catalogProjectedTopics2.Tombstone)),
				),
			).
			ORDER_BY(catalogProjectedPrerequisites.PrerequisiteID.ASC()).
			FETCH_FIRST(pg.IntExp(db.Param(limit))).
			ROWS_ONLY(),
	).
		AS("e")
	stmt := pg.SELECT(
		catalogProjectionState.ActiveGeneration,
		catalogProjectedTopics.TopicID.IS_NOT_NULL(),
		pg.CAST(pg.StringColumn("prerequisite_id").From(e)).AS_TEXT(),
	).
		FROM(
			catalogProjectionState.LEFT_JOIN(
				catalogProjectedTopics,
				pg.AND(
					catalogProjectedTopics.Generation.EQ(catalogProjectionState.ActiveGeneration),
					catalogProjectedTopics.TopicID.EQ(pg.StringExp(db.Param(id))),
					pg.NOT(catalogProjectedTopics.Tombstone),
				),
			).
				LEFT_JOIN(e, pg.RawBool("TRUE")),
		).
		WHERE(catalogProjectionState.Singleton).
		ORDER_BY(pg.StringColumn("prerequisite_id").From(e).ASC())
	rows, err := db.QueryRows(ctx, s.pool, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]string, 0, limit)
	for rows.Next() {
		var generation int64
		var exists bool
		var prerequisite *string
		if err := rows.Scan(&generation, &exists, &prerequisite); err != nil {
			return nil, err
		}
		if generation == 0 {
			return nil, ErrNotReady
		}
		if !exists {
			return nil, ErrNotFound
		}
		if prerequisite != nil {
			result = append(result, *prerequisite)
		}
	}

	return result, rows.Err()
}

func (s *Store) Prune(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var generation int64
		catalogProjectionRetired := table.CatalogProjectionRetired.FromSchema("")
		stmt := pg.SELECT(catalogProjectionRetired.Generation).
			FROM(catalogProjectionRetired).
			ORDER_BY(catalogProjectionRetired.Generation.ASC()).
			LIMIT(1).
			FOR(pg.UPDATE().SKIP_LOCKED())
		err := db.QueryRow(ctx, tx, stmt).Scan(&generation)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		edges := table.CatalogProjectedPrerequisites.FromSchema("")
		topics := table.CatalogProjectedTopics.FromSchema("")
		// ctid — системный столбец PostgreSQL, в generated-схему не входит.
		ctid := pg.Raw("ctid")
		expiredEdges := pg.SELECT(ctid).FROM(edges).WHERE(edges.Generation.EQ(pg.Int(generation))).
			ORDER_BY(edges.TopicID.ASC(), edges.PrerequisiteID.ASC()).LIMIT(500)
		expiredTopics := pg.SELECT(ctid).FROM(topics).WHERE(topics.Generation.EQ(pg.Int(generation))).
			ORDER_BY(topics.TopicID.ASC()).LIMIT(500)

		var remaining bool
		for _, cleanup := range []pg.Statement{
			edges.DELETE().WHERE(ctid.IN(expiredEdges)),
			topics.DELETE().WHERE(ctid.IN(expiredTopics)),
		} {
			tag, pruneErr := db.ExecStmt(ctx, tx, cleanup)
			if pruneErr != nil {
				return pruneErr
			}
			remaining = remaining || tag.RowsAffected() == 500
		}
		if remaining {
			return nil
		}
		catalogProjectionRetired2 := table.CatalogProjectionRetired.FromSchema("")
		stmt2 := catalogProjectionRetired2.DELETE().WHERE(catalogProjectionRetired2.Generation.EQ(pg.IntExp(db.Param(generation))))
		_, err = db.ExecStmt(ctx, tx, stmt2)

		return err
	})
}
