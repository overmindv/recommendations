package diagnostic

import (
	"context"
	"encoding/json"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
)

func assessments(ctx context.Context, tx pgx.Tx, actor string, session Session) ([]AssessedTask, error) {
	if len(session.Tasks) == 0 {
		return nil, nil
	}
	tasks, versions, topics := make([]string, 0, len(session.Tasks)), make([]string, 0, len(session.Tasks)), make([]string, 0, len(session.Tasks))
	for _, task := range session.Tasks {
		tasks, versions, topics = append(tasks, task.TaskID), append(versions, task.VersionID), append(topics, task.TopicID)
	}
	pValues := pg.SELECT(
		pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(tasks)).AS("uuid[]"))).AS("task_id"),
		pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(versions)).AS("uuid[]"))).AS("version_id"),
		pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]"))).AS("topic_id"),
	).AsTable("p_values")
	p := pg.LATERAL(
		pg.SELECT(
			pg.StringColumn("task_id").From(pValues).AS("task_id"),
			pg.StringColumn("version_id").From(pValues).AS("version_id"),
			pg.StringColumn("topic_id").From(pValues).AS("topic_id"),
			pg.ROW_NUMBER().OVER().AS("position"),
		).
			FROM(pValues),
	).
		AS("p")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
	o := pg.LATERAL(
		pg.SELECT(
			learningTaskOutcomes.SubmissionID.AS("submission_id"),
			learningTaskOutcomes.EventID.AS("event_id"),
			learningTaskOutcomes.CorrectionVersion.AS("correction_version"),
			learningTaskOutcomes.Verdict.AS("verdict"),
			learningTaskOutcomes.GradedAt.AS("graded_at"),
		).
			FROM(learningTaskOutcomes).
			WHERE(
				pg.AND(
					learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(actor))),
					learningTaskOutcomes.TaskID.EQ(pg.StringColumn("task_id").From(p)),
					learningTaskOutcomes.TaskVersionID.EQ(pg.StringColumn("version_id").From(p)),
					learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
					pg.StringColumn("topic_id").From(p).EQ(pg.ANY(learningTaskOutcomes.TopicIds)),
					learningTaskOutcomes.GradedAt.GT_EQ(pg.TimestampzExp(db.Param(session.StartedAt))),
					learningTaskOutcomes.GradedAt.LT(pg.TimestampzExp(db.Param(session.ExpiresAt))),
					learningTaskOutcomes.GradedAt.LT_EQ(db.StatementTimestamp()),
				),
			).
			ORDER_BY(learningTaskOutcomes.GradedAt.ASC(), learningTaskOutcomes.SubmissionID.ASC()).
			LIMIT(1),
	).
		AS("o")
	stmt := pg.SELECT(
		pg.CAST(pg.StringColumn("task_id").From(p)).AS_TEXT(),
		pg.CAST(pg.StringColumn("version_id").From(p)).AS_TEXT(),
		pg.CAST(pg.StringColumn("topic_id").From(p)).AS_TEXT(),
		pg.CAST(pg.StringColumn("submission_id").From(o)).AS_TEXT(),
		pg.CAST(pg.StringColumn("event_id").From(o)).AS_TEXT(),
		pg.IntegerColumn("correction_version").From(o),
		pg.StringColumn("verdict").From(o),
		pg.TimestampzColumn("graded_at").From(o),
	).
		FROM(p.INNER_JOIN(o, pg.RawBool("TRUE"))).
		ORDER_BY(pg.IntegerColumn("position").From(p).ASC())
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (AssessedTask, error) {
		var result AssessedTask
		err := row.Scan(&result.TaskID, &result.VersionID, &result.TopicID, &result.SubmissionID, &result.EventID, &result.CorrectionVersion, &result.Verdict, &result.GradedAt)

		return result, err
	})
}

func (p *Postgres) finalize(ctx context.Context, goal learnergoals.Goal, sessionID string, allowPartial bool) (Session, error) {
	var session Session
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := lockGoalVersion(ctx, tx, goal); err != nil {
			return err
		}
		var err error
		session, err = readSession(db.QueryRow(ctx, tx, sessionStatement(goal, true)))
		if err != nil {
			return err
		}
		if session.ID != sessionID {
			return ErrSessionChanged
		}
		if session.Status == Finalized || session.Status == Skipped {
			return nil
		}
		outcomes, err := assessments(ctx, tx, goal.UserID, session)
		if err != nil {
			return fmt.Errorf("read diagnostic outcomes: %w", err)
		}
		report := buildReport(goal.TargetTopics, session.Tasks, outcomes)
		session.Report = &report
		if report.Assessed < report.Assigned && !allowPartial {
			return nil
		}
		payload, err := json.Marshal(report)
		if err != nil {
			return fmt.Errorf("encode diagnostic report: %w", err)
		}
		diagnosticSessions2 := table.DiagnosticSessions.FromSchema("")
		stmt2 := diagnosticSessions2.UPDATE(diagnosticSessions2.Status, diagnosticSessions2.Report, diagnosticSessions2.FinalizedAt).
			SET(pg.RawString("'finalized'"), db.Param(payload), db.StatementTimestamp()).
			WHERE(diagnosticSessions2.ID.EQ(pg.StringExp(db.Param(session.ID)))).
			RETURNING(diagnosticSessions2.FinalizedAt)
		if err := db.QueryRow(ctx, tx, stmt2).Scan(&session.FinalizedAt); err != nil {
			return err
		}
		session.Status = Finalized

		return nil
	})
	if err != nil {
		return Session{}, fmt.Errorf("finalize diagnostic session: %w", err)
	}

	return session, nil
}
