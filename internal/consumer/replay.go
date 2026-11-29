package consumer

import (
	"context"
	"errors"
	"slices"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

// ReplayOutcome использует те же проверки границ, что и Kafka-приёмник.
type ReplayOutcome = taskResult

func DecodeReplayOutcome(raw []byte) (string, ReplayOutcome, error) {
	var wire taskEnvelope
	if len(raw) == 0 || len(raw) > maxEventBytes || !decodeJSON(raw, &wire) || !wire.valid(wire.AggregateID) {
		return "", ReplayOutcome{}, errors.New("invalid replay outcome")
	}
	slices.Sort(wire.Payload.Topics)

	return wire.ID, wire.Payload, nil
}

// Сохраняем согласованную старую коррекцию даже при доставке после новой версии.
func archiveOutcome(ctx context.Context, tx pgx.Tx, msg message) error {
	o := msg.outcome
	learningOutcomeHistory := table.LearningOutcomeHistory.FromSchema("")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
	learningEvidenceRejections := table.LearningEvidenceRejections.FromSchema("")
	learningEvidenceInbox := table.LearningEvidenceInbox.FromSchema("")
	learningTaskOutcomes2 := table.LearningTaskOutcomes.FromSchema("")
	stmt := learningOutcomeHistory.INSERT(
		learningOutcomeHistory.EventID,
		learningOutcomeHistory.SubmissionID,
		learningOutcomeHistory.LearnerID,
		learningOutcomeHistory.CorrectionVersion,
		learningOutcomeHistory.Proof,
	).
		QUERY(
			pg.SELECT(
				db.Param(msg.id),
				db.Param(o.SubmissionID),
				db.Param(o.LearnerID),
				db.Param(o.Correction),
				pg.Func(
					"jsonb_build_object",
					pg.RawString("'event_id'"),
					pg.CAST(db.Param(msg.id)).AS_UUID(),
					pg.RawString("'submission_id'"),
					pg.CAST(db.Param(o.SubmissionID)).AS_UUID(),
					pg.RawString("'learner_id'"),
					pg.CAST(db.Param(o.LearnerID)).AS_UUID(),
					pg.RawString("'correction_version'"),
					pg.CAST(db.Param(o.Correction)).AS_BIGINT(),
					pg.RawString("'task_id'"),
					pg.CAST(db.Param(o.TaskID)).AS_UUID(),
					pg.RawString("'task_version_id'"),
					pg.CAST(db.Param(o.VersionID)).AS_UUID(),
					pg.RawString("'topic_ids'"),
					pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(o.Topics)).AS("uuid[]")),
					pg.RawString("'verdict'"),
					pg.CAST(db.Param(o.Verdict)).AS_TEXT(),
					pg.RawString("'evidence_kind'"),
					pg.CAST(db.Param(o.kind())).AS_TEXT(),
					pg.RawString("'graded_at'"),
					pg.CAST(db.Param(o.GradedAt)).AS_TIMESTAMPZ(),
					pg.RawString("'topic_weights'"),
					pg.WRAP(
						pg.SELECT(learningTaskOutcomes.TopicWeights).
							FROM(learningTaskOutcomes).
							WHERE(learningTaskOutcomes.SubmissionID.EQ(pg.StringExp(db.Param(o.SubmissionID)))),
					),
				),
			).
				WHERE(
					pg.AND(
						pg.NOT(
							pg.EXISTS(
								pg.SELECT(pg.RawInt("1")).
									FROM(learningEvidenceRejections).
									WHERE(
										pg.AND(
											learningEvidenceRejections.Topic.EQ(pg.StringExp(db.Param(msg.topic))),
											learningEvidenceRejections.Partition.EQ(pg.IntExp(db.Param(msg.partition))),
											learningEvidenceRejections.MessageOffset.EQ(pg.IntExp(db.Param(msg.offset))),
										),
									),
							),
						),
						pg.EXISTS(
							pg.SELECT(pg.RawInt("1")).
								FROM(learningEvidenceInbox).
								WHERE(
									pg.AND(
										learningEvidenceInbox.Source.EQ(pg.RawString("'tasks'")),
										learningEvidenceInbox.EventID.EQ(pg.StringExp(db.Param(msg.id))),
										pg.NOT(learningEvidenceInbox.Rejected),
									),
								),
						),
						pg.EXISTS(
							pg.SELECT(pg.RawInt("1")).
								FROM(learningTaskOutcomes2).
								WHERE(
									pg.AND(
										learningTaskOutcomes2.SubmissionID.EQ(pg.StringExp(db.Param(o.SubmissionID))),
										learningTaskOutcomes2.LearnerID.EQ(pg.StringExp(db.Param(o.LearnerID))),
										learningTaskOutcomes2.TaskID.EQ(pg.StringExp(db.Param(o.TaskID))),
										learningTaskOutcomes2.TaskVersionID.EQ(pg.StringExp(db.Param(o.VersionID))),
										pg.BoolExp(pg.BinaryOperator(learningTaskOutcomes2.TopicIds, db.Param(o.Topics), "=")),
									),
								),
						),
					),
				),
		).
		ON_CONFLICT().
		DO_NOTHING()
	_, err := db.ExecStmt(ctx, tx, stmt)

	return err
}
