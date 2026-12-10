package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"sort"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
)

func (s *Store) ApplyChanges(ctx context.Context, expected State, page ChangePage) (bool, error) {
	return s.apply(ctx, expected, "replay", func(tx pgx.Tx, st *State) (bool, error) {
		if st.Rebuild || st.ActiveGeneration == 0 {
			return false, ErrConcurrent
		}
		if page.Watermark == nil || page.Through == nil || page.Changes == nil || len(page.Changes) > PageLimit {
			return false, &rejected{
				revision: st.Through,
				reason:   "invalid_replay_page",
			}
		}
		w, through := *page.Watermark, *page.Through
		if through < st.Through || through > w ||
			(st.ReplayWatermark != nil && w != *st.ReplayWatermark) ||
			(page.More && (through == st.Through || through >= w)) || (!page.More && through != w) {
			return false, &rejected{
				revision: st.Through,
				reason:   "invalid_replay_checkpoint",
			}
		}
		events := slices.Clone(page.Changes)
		sort.SliceStable(events, func(i, j int) bool { return events[i].Revision < events[j].Revision })
		if page.More && (len(events) == 0 || events[len(events)-1].Revision != through) {
			return false, &rejected{
				revision: st.Through,
				reason:   "incomplete_replay_page",
			}
		}
		if err := applyEvents(ctx, tx, *st, through, events); err != nil {
			return false, err
		}
		next := through != st.Through || st.ReplayWatermark != nil
		st.Through = through
		st.ReplayWatermark = nil
		catalogProjectionState := table.CatalogProjectionState.FromSchema("")
		stmt := catalogProjectionState.UPDATE(catalogProjectionState.LastSyncedAt).
			SET(db.StatementTimestamp()).
			WHERE(
				pg.AND(
					catalogProjectionState.Singleton,
					pg.OR(
						catalogProjectionState.LastSyncedAt.IS_NULL(),
						catalogProjectionState.LastSyncedAt.LT(pg.TimestampzExp(pg.BinaryOperator(
							db.StatementTimestamp(),
							pg.INTERVAL(5, pg.SECOND),
							"-",
						))),
					),
				),
			)
		if page.More {
			st.ReplayWatermark = &w
		} else if _, err := db.ExecStmt(ctx, tx, stmt); err != nil {
			return false, err
		}

		return next, nil
	})
}

type edgeKey struct {
	topic  string
	target string
}

func applyEvents(ctx context.Context, tx pgx.Tx, st State, through int64, events []Event) error {
	batch := &pgx.Batch{}
	seen := make(map[string][sha256.Size]byte, len(events))
	queued := make([]Event, 0, len(events))
	for _, event := range events {
		if event.Revision < 1 || event.Revision > through {
			return &rejected{
				revision: st.Through,
				reason:   "invalid_event_revision",
			}
		}
		if event.Revision <= st.Through {
			continue
		}
		if !planner.ValidID(event.ID) || event.AggregateVersion < 1 {
			return &rejected{
				revision: event.Revision,
				reason:   "invalid_event_identity",
			}
		}
		if err := event.Record.validate(); err != nil {
			return markRejected(err, event.Revision, event.ID)
		}
		body, err := json.Marshal(event)
		if err != nil {
			return err
		}
		fingerprint := sha256.Sum256(body)
		if previous, ok := seen[event.ID]; ok {
			if previous != fingerprint {
				return markRejected(invalid("conflicting_event_identity"), event.Revision, event.ID)
			}

			continue
		}
		seen[event.ID] = fingerprint
		queued = append(queued, event)
		catalogProjectionInbox := table.CatalogProjectionInbox.FromSchema("")
		stmt := catalogProjectionInbox.INSERT(
			catalogProjectionInbox.EventID,
			catalogProjectionInbox.Revision,
			catalogProjectionInbox.Fingerprint,
		).
			VALUES(event.ID, event.Revision, fingerprint[:]).
			ON_CONFLICT().
			DO_NOTHING()
		db.Queue(batch, stmt)

		r := event.Record
		if r.Kind == kindTopic && !r.Tombstone {
			catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("")
			stmt2 := pg.SELECT(
				pg.COALESCE(
					pg.WRAP(
						pg.SELECT(catalogProjectedTopics.Tombstone).
							FROM(catalogProjectedTopics).
							WHERE(
								pg.AND(
									catalogProjectedTopics.Generation.EQ(pg.IntExp(db.Param(st.ActiveGeneration))),
									catalogProjectedTopics.TopicID.EQ(pg.StringExp(db.Param(r.TopicID))),
									catalogProjectedTopics.Revision.LT(pg.IntExp(db.Param(event.Revision))),
								),
							),
					),
					pg.RawBool("FALSE"),
				),
			)
			db.Queue(batch, stmt2)
		}
		record, err := recordStatement(st.ActiveGeneration, event.Row, true)
		if err != nil {
			return err
		}
		db.Queue(batch, record)
	}
	if len(queued) == 0 {
		return nil
	}
	edges, restored, err := writeEvents(ctx, tx, batch, queued)
	if err != nil {
		return err
	}
	if restored != nil {
		return markRejected(validateGraph(ctx, tx, st.ActiveGeneration), restored.Revision, restored.ID)
	}
	toCheck := make([]Event, 0, len(edges))
	for _, event := range queued {
		r := event.Record
		if r.Kind == kindPrerequisite && !r.Tombstone &&
			edges[edgeKey{r.TopicID, r.PrerequisiteID}] == event.Revision {
			toCheck = append(toCheck, event)
		}
	}

	return validateEdges(ctx, tx, st.ActiveGeneration, toCheck)
}

func writeEvents(ctx context.Context, tx pgx.Tx, batch *pgx.Batch, queued []Event) (map[edgeKey]int64, *Event, error) {
	results := tx.SendBatch(ctx, batch)
	defer func() { _ = results.Close() }()
	edges := make(map[edgeKey]int64)
	var restored *Event
	for _, event := range queued {
		tag, err := results.Exec()
		if err != nil {
			return nil, nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, nil, markRejected(invalid("conflicting_event_identity"), event.Revision, event.ID)
		}
		r := event.Record
		if r.Kind == kindTopic && !r.Tombstone {
			var tombstone bool
			if scanErr := results.QueryRow().Scan(&tombstone); scanErr != nil {
				return nil, nil, scanErr
			}
			if tombstone {
				restored = &event
			}
		}
		tag, err = results.Exec()
		if err != nil {
			return nil, nil, err
		}
		if r.Kind == kindPrerequisite && tag.RowsAffected() == 1 {
			edges[edgeKey{r.TopicID, r.PrerequisiteID}] = event.Revision
		}
	}

	return edges, restored, results.Close()
}
