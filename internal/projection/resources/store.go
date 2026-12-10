package resources

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

var (
	errConcurrent    = errors.New("resource checkpoint changed")
	errNotReady      = errors.New("resource projection not initialized")
	errEventConflict = errors.New("conflicting resource event")
)

const maxSnapshotRows = 1000000
const pruneLimit = 500

type KafkaPosition struct {
	TopicID string          `json:"topic_id"`
	Offsets map[int32]int64 `json:"offsets"`
}

type checkpointProgress struct {
	Pending       int64          `json:"pending,omitempty"`
	Watermark     *int64         `json:"watermark,omitempty"`
	Cursor        string         `json:"cursor,omitempty"`
	Count         int            `json:"count,omitempty"`
	Floor         int64          `json:"floor,omitempty"`
	Through       int64          `json:"through,omitempty"`
	ReplayCeiling *int64         `json:"replay_ceiling,omitempty"`
	Kafka         *KafkaPosition `json:"kafka,omitempty"`
	Lagging       bool           `json:"lagging,omitempty"`
}

type checkpoint struct {
	Origin   Origin
	Revision int64
	Active   int64
	checkpointProgress
}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
	}
}

func scanCheckpoint(row pgx.Row, origin Origin) (checkpoint, error) {
	out := checkpoint{
		Origin: origin,
	}
	var raw []byte
	if err := row.Scan(&out.Revision, &out.Active, &raw); err != nil {
		return checkpoint{}, fmt.Errorf("read resource checkpoint: %w", err)
	}
	if err := json.Unmarshal(raw, &out.checkpointProgress); err != nil {
		return checkpoint{}, fmt.Errorf("decode resource checkpoint: %w", err)
	}

	return out, nil
}

func (s *Store) load(ctx context.Context, origin Origin) (checkpoint, error) {
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("")
	stmt := pg.SELECT(
		resourceProjectionCheckpoints.Revision,
		resourceProjectionCheckpoints.ActiveGeneration,
		resourceProjectionCheckpoints.Progress,
	).
		FROM(resourceProjectionCheckpoints).
		WHERE(resourceProjectionCheckpoints.Origin.EQ(pg.StringExp(db.Param(origin))))

	return scanCheckpoint(db.QueryRow(ctx, s.pool, stmt), origin)
}

func (s *Store) write(ctx context.Context, expected checkpoint, apply func(pgx.Tx, *checkpoint) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("")
		stmt := pg.SELECT(
			resourceProjectionCheckpoints.Revision,
			resourceProjectionCheckpoints.ActiveGeneration,
			resourceProjectionCheckpoints.Progress,
		).
			FROM(resourceProjectionCheckpoints).
			WHERE(resourceProjectionCheckpoints.Origin.EQ(pg.StringExp(db.Param(expected.Origin)))).
			FOR(pg.UPDATE())
		current, err := scanCheckpoint(db.QueryRow(ctx, tx, stmt), expected.Origin)
		if err != nil {
			return err
		}
		if current.Revision != expected.Revision {
			return errConcurrent
		}
		if applyErr := apply(tx, &current); applyErr != nil {
			return applyErr
		}
		progress, err := json.Marshal(current.checkpointProgress)
		if err != nil {
			return fmt.Errorf("encode resource checkpoint: %w", err)
		}
		resourceProjectionCheckpoints2 := table.ResourceProjectionCheckpoints.FromSchema("")
		stmt2 := resourceProjectionCheckpoints2.UPDATE(
			resourceProjectionCheckpoints2.Revision,
			resourceProjectionCheckpoints2.ActiveGeneration,
			resourceProjectionCheckpoints2.Progress,
		).
			SET(resourceProjectionCheckpoints2.Revision.ADD(pg.RawInt("1")), db.Param(current.Active), db.Param(progress)).
			WHERE(resourceProjectionCheckpoints2.Origin.EQ(pg.StringExp(db.Param(current.Origin))))
		_, err = db.ExecStmt(ctx, tx, stmt2)

		return err
	})
}

func (s *Store) beginSnapshot(ctx context.Context, expected checkpoint, position *KafkaPosition) error {
	if (expected.Origin == Content) != (position != nil) {
		return errInvalidPage
	}

	return s.write(ctx, expected, func(tx pgx.Tx, current *checkpoint) error {
		if err := retireGeneration(ctx, tx, current.Origin, current.Pending); err != nil {
			return err
		}
		current.checkpointProgress = checkpointProgress{
			Pending: current.Revision + 1,
			Kafka:   position,
			Lagging: true,
		}

		return nil
	})
}

func (s *Store) snapshotPage(ctx context.Context, expected checkpoint, page SnapshotPage) error {
	if expected.Pending == 0 {
		return errNotReady
	}
	if page.Watermark < 0 || expected.Count+len(page.Records) > maxSnapshotRows {
		return errInvalidPage
	}
	if err := validateSnapshot(page, expected.Watermark, expected.Cursor); err != nil {
		return err
	}

	return s.write(ctx, expected, func(tx pgx.Tx, current *checkpoint) error {
		records := make(map[string]Record, len(page.Records))
		for _, row := range page.Records {
			normalized, err := row.normalized(current.Origin)
			if err != nil {
				return err
			}
			records[normalized.ID] = normalized
		}
		batch := &pgx.Batch{}
		if err := queueRecords(batch, current.Origin, current.Pending, records); err != nil {
			return err
		}
		if err := sendResourceBatch(ctx, tx, batch); err != nil {
			return err
		}
		if page.NextCursor != "" {
			current.Watermark, current.Cursor = &page.Watermark, page.NextCursor
			current.Count += len(page.Records)

			return nil
		}
		if err := retireGeneration(ctx, tx, current.Origin, current.Active); err != nil {
			return err
		}
		current.Active, current.Pending = current.Pending, 0
		current.Floor, current.Through = page.Watermark, page.Watermark
		current.Watermark, current.Cursor, current.Count = nil, "", 0

		return nil
	})
}

func queueRecords(batch *pgx.Batch, origin Origin, generation int64, records map[string]Record) error {
	for _, record := range records {
		var revision string
		var payload []byte
		ids, weights := []string{}, []int{}
		if m := record.Metadata; m != nil {
			revision = m.RevisionID
			var err error
			payload, err = json.Marshal(m)
			if err != nil {
				return fmt.Errorf("encode resource metadata: %w", err)
			}
			for _, topic := range m.Topics {
				ids, weights = append(ids, topic.ID), append(weights, topic.Weight)
			}
		}
		resourceProjectionItems := table.ResourceProjectionItems.FromSchema("")
		updated := pg.CTE("updated").
			AS(
				resourceProjectionItems.INSERT(
					resourceProjectionItems.Origin,
					resourceProjectionItems.Generation,
					resourceProjectionItems.ResourceID,
					resourceProjectionItems.Version,
					resourceProjectionItems.RevisionID,
					resourceProjectionItems.Metadata,
				).
					VALUES(
						origin,
						generation,
						record.ID,
						record.Version,
						pg.CAST(pg.NULLIF(db.Param(revision), pg.RawString("''"))).AS_UUID(),
						pg.StringExp(pg.CAST(db.Param(payload)).AS("jsonb")),
					).
					ON_CONFLICT(resourceProjectionItems.Origin, resourceProjectionItems.Generation, resourceProjectionItems.ResourceID).
					DO_UPDATE(
						pg.SET(
							resourceProjectionItems.Version.SET(resourceProjectionItems.EXCLUDED.Version),
							resourceProjectionItems.RevisionID.SET(resourceProjectionItems.EXCLUDED.RevisionID),
							resourceProjectionItems.Metadata.SET(resourceProjectionItems.EXCLUDED.Metadata),
						).
							WHERE(resourceProjectionItems.Version.LT(resourceProjectionItems.EXCLUDED.Version)),
					).
					RETURNING(
						resourceProjectionItems.ResourceID.AS("resource_id"),
						pg.CAST(pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'EstimatedMinutes'"), "->>"))).
							AS_INTEGER().
							AS("minutes"),
					),
			)
		resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("t")
		u := updated.ALIAS("u")
		removed := pg.CTE("removed").
			AS(
				resourceProjectionTopics.DELETE().
					USING(u).
					WHERE(
						pg.AND(
							resourceProjectionTopics.Origin.EQ(pg.StringExp(db.Param(origin))),
							resourceProjectionTopics.Generation.EQ(pg.IntExp(db.Param(generation))),
							resourceProjectionTopics.ResourceID.EQ(pg.StringColumn("resource_id").From(u)),
							pg.NOT(
								resourceProjectionTopics.TopicID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(ids)).AS("uuid[]")))),
							),
						),
					),
			)
		resourceProjectionTopics2 := table.ResourceProjectionTopics.FromSchema("")
		u2 := updated.ALIAS("u")
		t := pg.LATERAL(
			pg.SELECT(
				pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(ids)).AS("uuid[]"))).AS("id"),
				pg.Func("unnest", pg.CAST(db.Param(weights)).AS_INTEGER_ARRAY()).AS("weight"),
			),
		).
			AS("t")
		stmt := pg.WITH(updated, removed)(
			resourceProjectionTopics2.INSERT(
				resourceProjectionTopics2.Origin,
				resourceProjectionTopics2.Generation,
				resourceProjectionTopics2.ResourceID,
				resourceProjectionTopics2.TopicID,
				resourceProjectionTopics2.Weight,
				resourceProjectionTopics2.DiagnosticMinutes,
			).
				QUERY(
					pg.SELECT(
						db.Param(origin),
						db.Param(generation),
						pg.StringColumn("resource_id").From(u2),
						pg.StringColumn("id").From(t),
						pg.IntegerColumn("weight").From(t),
						pg.CASE().
							WHEN(
								pg.AND(
									pg.StringExp(db.Param(origin)).EQ(pg.RawString("'tasks'")),
									pg.IntegerColumn("minutes").From(u2).BETWEEN(pg.RawInt("1"), pg.RawInt("20")),
								),
							).
							THEN(pg.IntegerColumn("minutes").From(u2)),
					).
						FROM(u2.CROSS_JOIN(t)),
				).
				ON_CONFLICT(
					resourceProjectionTopics2.Origin,
					resourceProjectionTopics2.Generation,
					resourceProjectionTopics2.ResourceID,
					resourceProjectionTopics2.TopicID,
				).
				DO_UPDATE(
					pg.SET(
						resourceProjectionTopics2.Weight.SET(resourceProjectionTopics2.EXCLUDED.Weight),
						resourceProjectionTopics2.DiagnosticMinutes.SET(resourceProjectionTopics2.EXCLUDED.DiagnosticMinutes),
					),
				),
		)
		db.Queue(batch, stmt)
	}

	return nil
}

func sendResourceBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch) error {
	if batch.Len() == 0 {
		return nil
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("write resource batch: %w", err)
	}

	return nil
}

func (s *Store) prune(ctx context.Context, origin Origin) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var generation int64
		resourceProjectionRetired := table.ResourceProjectionRetired.FromSchema("")
		stmt := pg.SELECT(resourceProjectionRetired.Generation).
			FROM(resourceProjectionRetired).
			WHERE(resourceProjectionRetired.Origin.EQ(pg.StringExp(db.Param(origin)))).
			ORDER_BY(resourceProjectionRetired.Generation.ASC()).
			LIMIT(1).
			FOR(pg.UPDATE().SKIP_LOCKED())
		err := db.QueryRow(ctx, tx, stmt).Scan(&generation)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("load retired resource generation: %w", err)
		}
		resourceProjectionItems := table.ResourceProjectionItems.FromSchema("")
		resourceProjectionItems2 := table.ResourceProjectionItems.FromSchema("")
		stmt2 := resourceProjectionItems.DELETE().
			WHERE(
				pg.AND(
					resourceProjectionItems.Origin.EQ(pg.StringExp(db.Param(origin))),
					resourceProjectionItems.Generation.EQ(pg.IntExp(db.Param(generation))),
					resourceProjectionItems.ResourceID.IN(
						pg.SELECT(resourceProjectionItems2.ResourceID).
							FROM(resourceProjectionItems2).
							WHERE(
								pg.AND(
									resourceProjectionItems2.Origin.EQ(pg.StringExp(db.Param(origin))),
									resourceProjectionItems2.Generation.EQ(pg.IntExp(db.Param(generation))),
								),
							).
							ORDER_BY(resourceProjectionItems2.ResourceID.ASC()).
							FETCH_FIRST(pg.IntExp(db.Param(pruneLimit))).
							ROWS_ONLY(),
					),
				),
			)
		items, err := db.ExecStmt(ctx, tx, stmt2)
		if err != nil {
			return fmt.Errorf("prune retired resources: %w", err)
		}
		resourceProjectionInbox := table.ResourceProjectionInbox.FromSchema("")
		resourceProjectionInbox2 := table.ResourceProjectionInbox.FromSchema("")
		stmt3 := resourceProjectionInbox.DELETE().
			WHERE(
				pg.AND(
					resourceProjectionInbox.Origin.EQ(pg.StringExp(db.Param(origin))),
					resourceProjectionInbox.Generation.EQ(pg.IntExp(db.Param(generation))),
					resourceProjectionInbox.EventID.IN(
						pg.SELECT(resourceProjectionInbox2.EventID).
							FROM(resourceProjectionInbox2).
							WHERE(
								pg.AND(
									resourceProjectionInbox2.Origin.EQ(pg.StringExp(db.Param(origin))),
									resourceProjectionInbox2.Generation.EQ(pg.IntExp(db.Param(generation))),
								),
							).
							ORDER_BY(resourceProjectionInbox2.EventID.ASC()).
							FETCH_FIRST(pg.IntExp(db.Param(pruneLimit))).
							ROWS_ONLY(),
					),
				),
			)
		inbox, err := db.ExecStmt(ctx, tx, stmt3)
		if err != nil {
			return fmt.Errorf("prune retired resource events: %w", err)
		}
		if items.RowsAffected() < pruneLimit && inbox.RowsAffected() < pruneLimit {
			resourceProjectionRetired2 := table.ResourceProjectionRetired.FromSchema("")
			stmt4 := resourceProjectionRetired2.DELETE().
				WHERE(
					pg.AND(
						resourceProjectionRetired2.Origin.EQ(pg.StringExp(db.Param(origin))),
						resourceProjectionRetired2.Generation.EQ(pg.IntExp(db.Param(generation))),
					),
				)
			_, err = db.ExecStmt(ctx, tx, stmt4)
		}

		return err
	})
}

func retireGeneration(ctx context.Context, tx pgx.Tx, origin Origin, generation int64) error {
	if generation == 0 {
		return nil
	}
	resourceProjectionRetired := table.ResourceProjectionRetired.FromSchema("")
	stmt := resourceProjectionRetired.INSERT(resourceProjectionRetired.Origin, resourceProjectionRetired.Generation).VALUES(origin, generation)
	_, err := db.ExecStmt(ctx, tx, stmt)
	if err != nil {
		return fmt.Errorf("retire resource generation: %w", err)
	}

	return nil
}
