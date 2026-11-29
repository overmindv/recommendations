package mastery

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

const observedSnapshotBatch = 8

type observedGoal struct {
	id      string
	actor   string
	version int64
	topics  []string
}

func (p *Postgres) RefreshObservedGoals(ctx context.Context, tx pgx.Tx, ids []string) ([]string, error) {
	if len(ids) == 0 || len(ids) > 1024 {
		return nil, errors.New("invalid affected goal count")
	}
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := pg.SELECT(
		pg.CAST(learnerGoals.ID).AS_TEXT(),
		pg.CAST(learnerGoals.UserID).AS_TEXT(),
		learnerGoals.Version,
		learnerGoals.TargetTopics,
	).
		FROM(learnerGoals).
		WHERE(
			pg.AND(learnerGoals.ID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(ids)).AS("uuid[]")))), learnerGoals.Active),
		).
		ORDER_BY(learnerGoals.UserID.ASC(), learnerGoals.ID.ASC()).
		FOR(pg.UPDATE())
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}
	goals, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (observedGoal, error) {
		var g observedGoal
		scanErr := row.Scan(&g.id, &g.actor, &g.version, &g.topics)

		return g, scanErr
	})
	if err != nil || len(goals) == 0 {
		return nil, err
	}
	var computed time.Time
	stmt2 := pg.SELECT(db.StatementTimestamp())
	if timestampErr := db.QueryRow(ctx, tx, stmt2).Scan(&computed); timestampErr != nil {
		return nil, timestampErr
	}
	batch := &pgx.Batch{}
	active := make([]string, 0, len(goals))
	var samples []evidence
	var actor string
	var truncated bool
	for _, g := range goals {
		if g.actor != actor {
			actor = g.actor
			clear(samples)
			samples, truncated, err = loadEvidenceInto(ctx, tx, actor, computed, samples[:0])
			if err != nil {
				return nil, err
			}
		}
		scores, used := summarize(p.policy, g.topics, samples, truncated)
		topics, marshalErr := json.Marshal(scores)
		if marshalErr != nil {
			return nil, marshalErr
		}
		events, submissions := make([]pgtype.UUID, len(used)), make([]pgtype.UUID, len(used))
		for i, row := range used {
			if err := events[i].Scan(row.EventID); err != nil {
				return nil, err
			}
			if err := submissions[i].Scan(row.SubmissionID); err != nil {
				return nil, err
			}
		}
		ids2 := pg.LATERAL(
			pg.SELECT(
				pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(events)).AS("uuid[]"))).AS("event_id"),
				pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(submissions)).AS("uuid[]"))).AS("submission_id"),
			),
		).
			AS("ids")
		requested := pg.CTE("requested").
			AS(
				pg.SELECT(
					pg.StringColumn("event_id").From(ids2).AS("event_id"),
					pg.StringColumn("submission_id").From(ids2).AS("submission_id"),
				).
					FROM(ids2),
			)
		masteryObservedEvidence := table.MasteryObservedEvidence.FromSchema("")
		existing := pg.CTE("existing").
			AS(
				pg.SELECT(
					masteryObservedEvidence.Slot.AS("slot"),
					masteryObservedEvidence.EventID.AS("event_id"),
					masteryObservedEvidence.SubmissionID.AS("submission_id"),
				).
					FROM(masteryObservedEvidence).
					WHERE(masteryObservedEvidence.GoalID.EQ(pg.StringExp(db.Param(g.id)))),
			)
		e := existing.ALIAS("e")
		r := requested.ALIAS("r")
		kept := pg.CTE("kept").
			AS(
				pg.SELECT(pg.IntegerColumn("slot").From(e).AS("slot")).
					FROM(
						e.INNER_JOIN(
							r,
							pg.StringColumn("event_id").From(e).
								EQ(pg.StringColumn("event_id").From(r)).
								AND(pg.StringColumn("submission_id").From(e).EQ(pg.StringColumn("submission_id").From(r))),
						),
					),
			)
		r2 := requested.ALIAS("r")
		e2 := existing.ALIAS("e")
		missing := pg.CTE("missing").
			AS(
				pg.SELECT(
					pg.StringColumn("event_id").From(r2).AS("event_id"),
					pg.StringColumn("submission_id").From(r2).AS("submission_id"),
					pg.ROW_NUMBER().OVER(pg.ORDER_BY(pg.StringColumn("event_id").From(r2).ASC())).AS("n"),
				).
					FROM(r2).
					WHERE(
						pg.NOT(
							pg.EXISTS(
								pg.SELECT(pg.RawInt("1")).
									FROM(e2).
									WHERE(
										pg.AND(
											pg.StringColumn("event_id").From(e2).EQ(pg.StringColumn("event_id").From(r2)),
											pg.StringColumn("submission_id").From(e2).EQ(pg.StringColumn("submission_id").From(r2)),
										),
									),
							),
						),
					),
			)
		slots := pg.LATERAL(pg.SELECT(pg.Func(
			"generate_series",
			pg.RawInt("1"),
			pg.CAST(db.Param(maxEvidence)).AS_INTEGER(),
		).AS("slot"))).
			AS("slots")
		k := kept.ALIAS("k")
		free := pg.CTE("free").
			AS(
				pg.SELECT(
					pg.IntegerColumn("slot").From(slots).AS("slot"),
					pg.ROW_NUMBER().OVER(pg.ORDER_BY(pg.IntegerColumn("slot").From(slots).ASC())).AS("n"),
				).
					FROM(slots).
					WHERE(
						pg.NOT(
							pg.EXISTS(
								pg.SELECT(pg.RawInt("1")).FROM(k).WHERE(pg.IntegerColumn("slot").From(k).EQ(pg.IntegerColumn("slot").From(slots))),
							),
						),
					),
			)
		masteryObservedEvidence2 := table.MasteryObservedEvidence.FromSchema("")
		m := missing.ALIAS("m")
		f := free.ALIAS("f")
		learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("").AS("o")
		written := pg.CTE("written").
			AS(
				masteryObservedEvidence2.INSERT(
					masteryObservedEvidence2.GoalID,
					masteryObservedEvidence2.Slot,
					masteryObservedEvidence2.EventID,
					masteryObservedEvidence2.SubmissionID,
					masteryObservedEvidence2.Proof,
				).
					QUERY(
						pg.SELECT(
							db.Param(g.id),
							pg.IntegerColumn("slot").From(f),
							learningTaskOutcomes.EventID,
							learningTaskOutcomes.SubmissionID,
							pg.Func(
								"jsonb_strip_nulls",
								pg.Func(
									"jsonb_build_object",
									pg.RawString("'task_id'"),
									learningTaskOutcomes.TaskID,
									pg.RawString("'task_version_id'"),
									learningTaskOutcomes.TaskVersionID,
									pg.RawString("'submission_id'"),
									learningTaskOutcomes.SubmissionID,
									pg.RawString("'event_id'"),
									learningTaskOutcomes.EventID,
									pg.RawString("'correction_version'"),
									learningTaskOutcomes.CorrectionVersion,
									pg.RawString("'graded_at'"),
									learningTaskOutcomes.GradedAt,
									pg.RawString("'verdict'"),
									learningTaskOutcomes.Verdict,
									pg.RawString("'topic_ids'"),
									learningTaskOutcomes.TopicIds,
									pg.RawString("'topic_weights'"),
									learningTaskOutcomes.TopicWeights,
								),
							),
						).
							FROM(
								m.INNER_JOIN(f, pg.IntegerColumn("n").From(m).EQ(pg.IntegerColumn("n").From(f))).
									INNER_JOIN(
										learningTaskOutcomes,
										pg.AND(
											learningTaskOutcomes.SubmissionID.EQ(pg.StringColumn("submission_id").From(m)),
											learningTaskOutcomes.EventID.EQ(pg.StringColumn("event_id").From(m)),
										),
									),
							).
							WHERE(
								pg.AND(
									learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(g.actor))),
									learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
								),
							),
					).
					ON_CONFLICT(masteryObservedEvidence2.GoalID, masteryObservedEvidence2.Slot).
					DO_UPDATE(
						pg.SET(
							masteryObservedEvidence2.EventID.SET(masteryObservedEvidence2.EXCLUDED.EventID),
							masteryObservedEvidence2.SubmissionID.SET(masteryObservedEvidence2.EXCLUDED.SubmissionID),
							masteryObservedEvidence2.Proof.SET(masteryObservedEvidence2.EXCLUDED.Proof),
						),
					).
					RETURNING(pg.RawInt("1")),
			)
		masteryBaselines := table.MasteryBaselines.FromSchema("")
		excluded := masteryBaselines.EXCLUDED
		proofRefs := pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(events)).AS("uuid[]"))
		retained := pg.WRAP(pg.SELECT(pg.COUNT(pg.STAR)).FROM(kept))
		inserted := pg.WRAP(pg.SELECT(pg.COUNT(pg.STAR)).FROM(written))
		resolvedProofs := pg.IntExp(pg.BinaryOperator(retained, inserted, "+"))
		saveBaseline := masteryBaselines.INSERT(
			masteryBaselines.GoalID,
			masteryBaselines.GoalVersion,
			masteryBaselines.PolicyRevision,
			masteryBaselines.ComputedAt,
			masteryBaselines.Topics,
			masteryBaselines.Evidence,
			masteryBaselines.Truncated,
			masteryBaselines.EvidenceRefs,
		).
			QUERY(pg.SELECT(
				db.Param(g.id),
				db.Param(g.version),
				db.Param(p.policy.Revision),
				db.Param(computed),
				pg.CAST(db.Param(topics)).AS("jsonb"),
				pg.CAST(pg.RawString("'[]'")).AS("jsonb"),
				db.Param(truncated),
				proofRefs,
			).WHERE(resolvedProofs.EQ(pg.CARDINALITY(proofRefs)))).
			ON_CONFLICT(masteryBaselines.GoalID).
			DO_UPDATE(pg.SET(
				masteryBaselines.GoalVersion.SET(excluded.GoalVersion),
				masteryBaselines.PolicyRevision.SET(excluded.PolicyRevision),
				masteryBaselines.ComputedAt.SET(excluded.ComputedAt),
				masteryBaselines.Topics.SET(excluded.Topics),
				masteryBaselines.Evidence.SET(excluded.Evidence),
				masteryBaselines.Truncated.SET(excluded.Truncated),
				masteryBaselines.EvidenceRefs.SET(excluded.EvidenceRefs),
			))
		observedSnapshot := db.Materialized(
			pg.WITH(requested, existing, kept, missing, free, written)(saveBaseline),
			"requested",
			"existing",
			"kept",
		)
		db.Queue(batch, observedSnapshot).Exec(checkObservedSnapshot)
		active = append(active, g.id)
		if batch.Len() == observedSnapshotBatch {
			if flushErr := tx.SendBatch(ctx, batch).Close(); flushErr != nil {
				return nil, flushErr
			}
			batch = &pgx.Batch{}
		}
	}
	if batch.Len() != 0 {
		if flushErr := tx.SendBatch(ctx, batch).Close(); flushErr != nil {
			return nil, flushErr
		}
	}

	return active, nil
}

func checkObservedSnapshot(tag pgconn.CommandTag) error {
	if tag.RowsAffected() != 1 {
		return errors.New("mastery evidence changed while saving snapshot")
	}

	return nil
}

// Занимаем только слоты, на которые не ссылается новый снимок.
