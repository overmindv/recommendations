package consumer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	completionqueue "github.com/overmindv/recommendations/internal/completion/queue"
	"github.com/overmindv/recommendations/internal/mastery"
)

const batchLimit = 32
const outcomeConflict = "outcome_conflict"

type Postgres struct {
	pool             *pgxpool.Pool
	rebuildDelay     time.Duration
	baselines        *mastery.Postgres
	completionChecks bool
}

func NewPostgres(pool *pgxpool.Pool) *Postgres {
	return &Postgres{
		pool: pool,
	}
}

func (p Postgres) WithCompletionChecks() *Postgres {
	p.completionChecks = true

	return &p
}

func NewPostgresWithPlanChanges(pool *pgxpool.Pool, delay time.Duration, baselines *mastery.Postgres) (*Postgres, error) {
	if delay < time.Second || delay > 5*time.Minute || baselines == nil {
		return nil, errors.New("invalid study plan change configuration")
	}

	return &Postgres{
		pool:         pool,
		rebuildDelay: delay,
		baselines:    baselines,
	}, nil
}

func (p *Postgres) apply(ctx context.Context, messages []message) error {
	if len(messages) < 1 || len(messages) > batchLimit {
		return errors.New("invalid evidence batch size")
	}

	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		var paused bool
		evidenceReplayClock := table.EvidenceReplayClock.FromSchema("")
		stmt := pg.SELECT(pg.COALESCE(evidenceReplayClock.PausedUntil.GT(db.ClockTimestamp()), pg.RawBool("FALSE"))).
			FROM(evidenceReplayClock).
			WHERE(evidenceReplayClock.Singleton).
			FOR(pg.UPDATE())
		if err := db.QueryRow(ctx, tx, stmt).Scan(&paused); err != nil {
			return err
		}
		if paused {
			return errors.New("evidence ingestion paused for replay")
		}
		evidenceReplayClock2 := table.EvidenceReplayClock.FromSchema("")
		stmt2 := evidenceReplayClock2.UPDATE(evidenceReplayClock2.LiveRevision).
			SET(evidenceReplayClock2.LiveRevision.ADD(pg.RawInt("1"))).
			WHERE(evidenceReplayClock2.Singleton)
		if _, err := db.ExecStmt(ctx, tx, stmt2); err != nil {
			return err
		}
		checks, changes, err := applyBatch(ctx, tx, messages, p.rebuildDelay > 0 || p.completionChecks)
		if err != nil {
			return fmt.Errorf("write evidence batch: %w", err)
		}
		for _, check := range checks {
			if err := check.verify(ctx, tx); err != nil {
				return fmt.Errorf("check evidence replay: %w", err)
			}
		}
		for _, msg := range messages {
			if msg.outcome != nil && msg.reject == "" {
				if archiveErr := archiveOutcome(ctx, tx, msg); archiveErr != nil {
					return archiveErr
				}
			}
		}
		if p.rebuildDelay > 0 && len(changes) != 0 {
			submissions := make([]string, 0, len(changes))
			for _, change := range changes {
				submissions = append(submissions, change.submission)
			}
			if rebuildErr := updateLearningPlans(ctx, tx, submissions, p.rebuildDelay, p.baselines); rebuildErr != nil {
				return fmt.Errorf("apply evidence to study plans: %w", rebuildErr)
			}
		}

		if p.completionChecks && len(changes) != 0 {
			learners := make([]string, 0, len(changes))
			for _, change := range changes {
				learners = append(learners, change.learner)
			}
			if scheduleErr := completionqueue.Request(ctx, tx, learners); scheduleErr != nil {
				return fmt.Errorf("schedule goal completion checks: %w", scheduleErr)
			}
		}

		return nil
	})
}

type replayCheck struct {
	msg       message
	duplicate bool
}

type outcomeChange struct {
	submission string
	learner    string
}

func applyBatch(ctx context.Context, tx pgx.Tx, messages []message, collect bool) ([]replayCheck, []outcomeChange, error) {
	batch := &pgx.Batch{}
	for _, msg := range messages {
		switch {
		case msg.reject != "":
			learningEvidenceRejections := table.LearningEvidenceRejections.FromSchema("")
			stmt := learningEvidenceRejections.INSERT(
				learningEvidenceRejections.Topic,
				learningEvidenceRejections.Partition,
				learningEvidenceRejections.MessageOffset,
				learningEvidenceRejections.Reason,
			).
				VALUES(msg.topic, msg.partition, msg.offset, msg.reject).
				ON_CONFLICT().
				DO_NOTHING()
			db.Queue(batch, stmt)
		case msg.outcome != nil:
			p := msg.outcome
			learningEvidenceInbox := table.LearningEvidenceInbox.FromSchema("")
			newEvent := pg.CTE("new_event").
				AS(
					learningEvidenceInbox.INSERT(
						learningEvidenceInbox.Source,
						learningEvidenceInbox.EventID,
						learningEvidenceInbox.Fingerprint,
					).
						VALUES(msg.source, msg.id, msg.fingerprint[:]).
						ON_CONFLICT().
						DO_NOTHING().
						RETURNING(learningEvidenceInbox.EventID.AS("event_id")),
				)
			learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("").AS("o")
			resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("").AS("c")
			resourceProjectionItems := table.ResourceProjectionItems.FromSchema("").AS("i")
			resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("t")
			applied2 := pg.CTE("applied").
				AS(
					learningTaskOutcomes.INSERT(
						learningTaskOutcomes.EventID,
						learningTaskOutcomes.SubmissionID,
						learningTaskOutcomes.LearnerID,
						learningTaskOutcomes.TaskID,
						learningTaskOutcomes.TaskVersionID,
						learningTaskOutcomes.TopicIds,
						learningTaskOutcomes.Verdict,
						learningTaskOutcomes.EvidenceKind,
						learningTaskOutcomes.GradedAt,
						learningTaskOutcomes.CorrectionVersion,
						learningTaskOutcomes.TopicWeights,
					).
						QUERY(
							pg.SELECT(
								pg.StringColumn("event_id").From(newEvent),
								pg.CAST(db.Param(p.SubmissionID)).AS_UUID(),
								pg.CAST(db.Param(p.LearnerID)).AS_UUID(),
								pg.CAST(db.Param(p.TaskID)).AS_UUID(),
								pg.CAST(db.Param(p.VersionID)).AS_UUID(),
								pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(p.Topics)).AS("uuid[]")),
								pg.CAST(db.Param(p.Verdict)).AS_TEXT(),
								pg.CAST(db.Param(p.kind())).AS_TEXT(),
								pg.CAST(db.Param(p.GradedAt)).AS_TIMESTAMPZ(),
								pg.CAST(db.Param(p.Correction)).AS_BIGINT(),
								pg.WRAP(
									pg.SELECT(
										pg.CustomExpression(
											pg.Token("array_agg("),
											resourceProjectionTopics.Weight,
											pg.Token("ORDER BY"),
											resourceProjectionTopics.TopicID,
											pg.Token(")"),
										),
									).
										FROM(
											resourceProjectionCheckpoints.INNER_JOIN(
												resourceProjectionItems,
												pg.AND(
													resourceProjectionItems.Origin.EQ(resourceProjectionCheckpoints.Origin),
													resourceProjectionItems.Generation.EQ(resourceProjectionCheckpoints.ActiveGeneration),
													resourceProjectionItems.ResourceID.EQ(pg.CAST(db.Param(p.TaskID)).AS_UUID()),
													resourceProjectionItems.RevisionID.EQ(pg.CAST(db.Param(p.VersionID)).AS_UUID()),
												),
											).
												INNER_JOIN(
													resourceProjectionTopics,
													pg.AND(
														resourceProjectionTopics.Origin.EQ(resourceProjectionItems.Origin),
														resourceProjectionTopics.Generation.EQ(resourceProjectionItems.Generation),
														resourceProjectionTopics.ResourceID.EQ(resourceProjectionItems.ResourceID),
													),
												),
										).
										WHERE(
											pg.AND(
												resourceProjectionCheckpoints.Origin.EQ(pg.RawString("'tasks'")),
												resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0")),
												resourceProjectionTopics.TopicID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(p.Topics)).AS("uuid[]")))),
											),
										).
										HAVING(
											pg.COUNT(pg.STAR).
												EQ(pg.CARDINALITY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(p.Topics)).AS("uuid[]")))),
										),
								),
							).
								FROM(newEvent),
						).
						ON_CONFLICT(learningTaskOutcomes.SubmissionID).
						DO_UPDATE(
							pg.SET(
								learningTaskOutcomes.EventID.SET(learningTaskOutcomes.EXCLUDED.EventID),
								learningTaskOutcomes.Verdict.SET(learningTaskOutcomes.EXCLUDED.Verdict),
								learningTaskOutcomes.EvidenceKind.SET(learningTaskOutcomes.EXCLUDED.EvidenceKind),
								learningTaskOutcomes.GradedAt.SET(learningTaskOutcomes.EXCLUDED.GradedAt),
								learningTaskOutcomes.CorrectionVersion.SET(learningTaskOutcomes.EXCLUDED.CorrectionVersion),
							).
								WHERE(
									pg.AND(
										learningTaskOutcomes.CorrectionVersion.LT(learningTaskOutcomes.EXCLUDED.CorrectionVersion),
										pg.ROW(
											learningTaskOutcomes.LearnerID,
											learningTaskOutcomes.TaskID,
											learningTaskOutcomes.TaskVersionID,
											learningTaskOutcomes.TopicIds,
										).
											EQ(
												pg.ROW(
													learningTaskOutcomes.EXCLUDED.LearnerID,
													learningTaskOutcomes.EXCLUDED.TaskID,
													learningTaskOutcomes.EXCLUDED.TaskVersionID,
													learningTaskOutcomes.EXCLUDED.TopicIds,
												),
											),
									),
								),
						).
						RETURNING(pg.RawInt("1")),
				)
			stmt2 := pg.WITH(newEvent, applied2)(pg.SELECT(
				pg.EXISTS(pg.SELECT(pg.RawInt("1")).FROM(newEvent)),
				pg.EXISTS(pg.SELECT(pg.RawInt("1")).FROM(applied2)),
			))
			db.Queue(batch, stmt2)
		default:
			r := msg.read
			learningEvidenceInbox2 := table.LearningEvidenceInbox.FromSchema("")
			newEvent2 := pg.CTE("new_event").
				AS(
					learningEvidenceInbox2.INSERT(
						learningEvidenceInbox2.Source,
						learningEvidenceInbox2.EventID,
						learningEvidenceInbox2.Fingerprint,
					).
						VALUES(msg.source, msg.id, msg.fingerprint[:]).
						ON_CONFLICT().
						DO_NOTHING().
						RETURNING(learningEvidenceInbox2.EventID.AS("event_id")),
				)
			learningMaterialReads := table.LearningMaterialReads.FromSchema("").AS("r")
			applied3 := pg.CTE("applied").
				AS(
					learningMaterialReads.INSERT(
						learningMaterialReads.EventID,
						learningMaterialReads.LearnerID,
						learningMaterialReads.MaterialID,
						learningMaterialReads.RevisionID,
						learningMaterialReads.ConfirmedAt,
					).
						QUERY(
							pg.SELECT(
								pg.StringColumn("event_id").From(newEvent2),
								pg.CAST(db.Param(r.LearnerID)).AS_UUID(),
								pg.CAST(db.Param(r.MaterialID)).AS_UUID(),
								pg.CAST(db.Param(r.RevisionID)).AS_UUID(),
								pg.CAST(db.Param(r.At)).AS_TIMESTAMPZ(),
							).
								FROM(newEvent2),
						).
						ON_CONFLICT(learningMaterialReads.LearnerID, learningMaterialReads.MaterialID, learningMaterialReads.RevisionID).
						DO_UPDATE(
							pg.SET(
								learningMaterialReads.EventID.SET(learningMaterialReads.EXCLUDED.EventID),
								learningMaterialReads.ConfirmedAt.SET(learningMaterialReads.EXCLUDED.ConfirmedAt),
							).
								WHERE(
									pg.ROW(learningMaterialReads.EXCLUDED.ConfirmedAt, learningMaterialReads.EXCLUDED.EventID).
										LT(pg.ROW(learningMaterialReads.ConfirmedAt, learningMaterialReads.EventID)),
								),
						).
						RETURNING(pg.RawInt("1")),
				)
			stmt3 := pg.WITH(newEvent2, applied3)(pg.SELECT(
				pg.EXISTS(pg.SELECT(pg.RawInt("1")).FROM(newEvent2)),
				pg.EXISTS(pg.SELECT(pg.RawInt("1")).FROM(applied3)),
			))
			db.Queue(batch, stmt3)
		}
	}
	results := tx.SendBatch(ctx, batch)
	defer func() { _ = results.Close() }()
	var checks []replayCheck
	var changes []outcomeChange
	for _, msg := range messages {
		if msg.reject != "" {
			if _, err := results.Exec(); err != nil {
				return nil, nil, err
			}

			continue
		}
		var inserted, applied bool
		if err := results.QueryRow().Scan(&inserted, &applied); err != nil {
			return nil, nil, err
		}
		if !inserted || (msg.outcome != nil && !applied) {
			checks = append(checks, replayCheck{msg, !inserted})
		}
		if collect && applied && msg.outcome != nil && (msg.outcome.kind() == independentEvidence || msg.outcome.Correction > 1) {
			changes = append(changes, outcomeChange{msg.outcome.SubmissionID, msg.outcome.LearnerID})
		}
	}

	return checks, changes, results.Close()
}

func (c replayCheck) verify(ctx context.Context, tx pgx.Tx) error {
	msg := c.msg
	reason := ""
	if c.duplicate {
		var digest []byte
		var rejected *bool

		learningEvidenceInbox := table.LearningEvidenceInbox.FromSchema("")
		stmt := pg.SELECT(learningEvidenceInbox.Fingerprint, learningEvidenceInbox.Rejected).
			FROM(learningEvidenceInbox).
			WHERE(
				pg.AND(
					learningEvidenceInbox.Source.EQ(pg.StringExp(db.Param(msg.source))),
					learningEvidenceInbox.EventID.EQ(pg.StringExp(db.Param(msg.id))),
				),
			)
		if err := db.QueryRow(ctx, tx, stmt).Scan(&digest, &rejected); err != nil {
			return err
		}
		if !bytes.Equal(digest, msg.fingerprint[:]) {
			reason = "event_id_conflict"
		} else if rejected != nil && *rejected {
			reason = outcomeConflict
		}
	} else {
		p := msg.outcome

		var consistent bool
		learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
		stmt2 := pg.SELECT(
			pg.AND(
				pg.ROW(
					learningTaskOutcomes.LearnerID,
					learningTaskOutcomes.TaskID,
					learningTaskOutcomes.TaskVersionID,
					learningTaskOutcomes.TopicIds,
				).
					EQ(
						pg.ROW(
							pg.CAST(db.Param(p.LearnerID)).AS_UUID(),
							pg.CAST(db.Param(p.TaskID)).AS_UUID(),
							pg.CAST(db.Param(p.VersionID)).AS_UUID(),
							pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(p.Topics)).AS("uuid[]")),
						),
					),
				pg.OR(
					learningTaskOutcomes.CorrectionVersion.GT(pg.IntExp(db.Param(p.Correction))),
					pg.AND(
						learningTaskOutcomes.CorrectionVersion.EQ(pg.IntExp(db.Param(p.Correction))),
						pg.ROW(learningTaskOutcomes.Verdict, learningTaskOutcomes.EvidenceKind, learningTaskOutcomes.GradedAt).
							EQ(pg.ROW(db.Param(p.Verdict), db.Param(p.kind()), db.Param(p.GradedAt))),
					),
				),
			),
		).
			FROM(learningTaskOutcomes).
			WHERE(learningTaskOutcomes.SubmissionID.EQ(pg.StringExp(db.Param(p.SubmissionID))))
		if err := db.QueryRow(ctx, tx, stmt2).Scan(&consistent); err != nil {
			return err
		}
		if !consistent {
			reason = outcomeConflict
		}
	}
	if reason != "" {
		if !c.duplicate {
			learningEvidenceInbox2 := table.LearningEvidenceInbox.FromSchema("")
			stmt3 := learningEvidenceInbox2.UPDATE(learningEvidenceInbox2.Rejected).
				SET(pg.RawBool("TRUE")).
				WHERE(
					pg.AND(
						learningEvidenceInbox2.Source.EQ(pg.StringExp(db.Param(msg.source))),
						learningEvidenceInbox2.EventID.EQ(pg.StringExp(db.Param(msg.id))),
					),
				)
			if _, err := db.ExecStmt(ctx, tx, stmt3); err != nil {
				return err
			}
		}
		learningEvidenceRejections := table.LearningEvidenceRejections.FromSchema("")
		stmt4 := learningEvidenceRejections.INSERT(
			learningEvidenceRejections.Topic,
			learningEvidenceRejections.Partition,
			learningEvidenceRejections.MessageOffset,
			learningEvidenceRejections.Reason,
		).
			VALUES(msg.topic, msg.partition, msg.offset, reason).
			ON_CONFLICT().
			DO_NOTHING()
		_, err := db.ExecStmt(ctx, tx, stmt4)

		return err
	}

	return nil
}
