package consumer

import (
	"context"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/mastery"
)

func updateLearningPlans(ctx context.Context, tx pgx.Tx, submissions []string, delay time.Duration, baselines *mastery.Postgres) error {
	wanted := pg.LATERAL(
		pg.SELECT(pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(submissions)).AS("uuid[]"))).AS("id")),
	).
		AS("wanted")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("").AS("o")
	earlier := table.LearningTaskOutcomes.FromSchema("").AS("earlier")
	changed := pg.CTE("changed").
		AS(
			pg.SELECT(learningTaskOutcomes.LearnerID.AS("learner_id"), learningTaskOutcomes.TopicIds.AS("topic_ids")).
				FROM(wanted.INNER_JOIN(learningTaskOutcomes, learningTaskOutcomes.SubmissionID.EQ(pg.StringColumn("id").From(wanted)))).
				WHERE(
					pg.OR(
						learningTaskOutcomes.CorrectionVersion.GT(pg.RawInt("1")),
						pg.AND(
							learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
							pg.WRAP(
								pg.SELECT(earlier.SubmissionID).
									FROM(earlier).
									WHERE(
										pg.AND(
											earlier.LearnerID.EQ(learningTaskOutcomes.LearnerID),
											earlier.TaskID.EQ(learningTaskOutcomes.TaskID),
											earlier.EvidenceKind.EQ(pg.RawString("'independent'")),
											pg.ROW(earlier.GradedAt, earlier.SubmissionID).
												LT(pg.ROW(learningTaskOutcomes.GradedAt, learningTaskOutcomes.SubmissionID)),
										),
									).
									ORDER_BY(earlier.GradedAt.ASC(), earlier.SubmissionID.ASC()).
									LIMIT(1),
							).
								IS_NULL(),
						),
					),
				),
		)
	c := changed.ALIAS("c")
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	studyPlanHeads := table.StudyPlanHeads.FromSchema("").AS("h")
	studyPlanVersions := table.StudyPlanVersions.FromSchema("").AS("v")
	item := table.StudyPlanItems.FromSchema("").AS("item")
	stmt := db.Materialized(
		pg.WITH(changed)(
			pg.SELECT(pg.CAST(learnerGoals.ID).AS_TEXT()).
				DISTINCT().
				FROM(
					c.INNER_JOIN(learnerGoals, learnerGoals.UserID.EQ(pg.StringColumn("learner_id").From(c))).
						LEFT_JOIN(studyPlanHeads, studyPlanHeads.GoalID.EQ(learnerGoals.ID)).
						LEFT_JOIN(
							studyPlanVersions,
							pg.AND(studyPlanVersions.GoalID.EQ(studyPlanHeads.GoalID), studyPlanVersions.Version.EQ(studyPlanHeads.Version)),
						),
				).
				WHERE(
					pg.AND(
						learnerGoals.Active,
						pg.OR(
							learnerGoals.TargetTopics.OVERLAP(pg.StringArrayColumn("topic_ids").From(c)),
							studyPlanVersions.ScopeTopics.OVERLAP(pg.StringArrayColumn("topic_ids").From(c)),
							pg.EXISTS(
								pg.SELECT(pg.RawInt("1")).
									FROM(item).
									WHERE(
										pg.AND(
											item.GoalID.EQ(learnerGoals.ID),
											item.PlanVersion.EQ(studyPlanHeads.Version),
											pg.OR(
												item.TopicID.EQ(pg.ANY(pg.StringArrayColumn("topic_ids").From(c))),
												item.RequiresChecks.OVERLAP(pg.StringArrayColumn("topic_ids").From(c)),
											),
										),
									),
							),
						),
					),
				).
				ORDER_BY(pg.CAST(learnerGoals.ID).AS_TEXT().ASC()).
				LIMIT(1025),
		),
		"changed",
	)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return err
	}
	goals, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(goals) == 0 {
		return err
	}
	active, err := baselines.RefreshObservedGoals(ctx, tx, goals)
	if err != nil || len(active) == 0 {
		return err
	}
	studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("").AS("q")
	studyPlanHeads2 := table.StudyPlanHeads.FromSchema("").AS("h")
	studyPlanFeedbackState := table.StudyPlanFeedbackState.FromSchema("").AS("f")
	stmt2 := studyPlanRebuilds.INSERT(
		studyPlanRebuilds.GoalID,
		studyPlanRebuilds.FirstRequestedAt,
		studyPlanRebuilds.RequestedAt,
		studyPlanRebuilds.AvailableAt,
	).
		QUERY(
			pg.SELECT(
				studyPlanHeads2.GoalID,
				db.StatementTimestamp(),
				db.StatementTimestamp(),
				pg.BinaryOperator(
					db.StatementTimestamp(),
					pg.BinaryOperator(pg.CAST(db.Param(delay.Microseconds())).AS_BIGINT(), pg.INTERVAL(1, pg.MICROSECOND), "*"),
					"+",
				),
			).
				FROM(studyPlanHeads2.LEFT_JOIN(studyPlanFeedbackState, studyPlanFeedbackState.GoalID.EQ(studyPlanHeads2.GoalID))).
				WHERE(
					pg.AND(
						studyPlanHeads2.GoalID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(active)).AS("uuid[]")))),
						studyPlanFeedbackState.PausedAt.IS_NULL(),
					),
				).
				ORDER_BY(studyPlanHeads2.GoalID.ASC()),
		).
		ON_CONFLICT(studyPlanRebuilds.GoalID).
		DO_UPDATE(
			pg.SET(
				studyPlanRebuilds.Revision.SET(studyPlanRebuilds.Revision.ADD(pg.RawInt("1"))),
				studyPlanRebuilds.RequestedAt.SET(pg.TimestampzExp(pg.GREATEST(
					studyPlanRebuilds.RequestedAt,
					studyPlanRebuilds.EXCLUDED.RequestedAt,
				))),
				studyPlanRebuilds.AvailableAt.SET(
					pg.TimestampzExp(
						pg.CASE().
							WHEN(studyPlanRebuilds.Priority).
							THEN(studyPlanRebuilds.AvailableAt).
							ELSE(
								pg.LEAST(
									pg.BinaryOperator(
										studyPlanRebuilds.FirstRequestedAt,
										pg.BinaryOperator(
											pg.RawInt("4").MUL(pg.CAST(db.Param(delay.Microseconds())).AS_BIGINT()),
											pg.INTERVAL(1, pg.MICROSECOND),
											"*",
										),
										"+",
									),
									pg.GREATEST(studyPlanRebuilds.AvailableAt, studyPlanRebuilds.EXCLUDED.AvailableAt),
								),
							),
					),
				),
			),
		)
	_, err = db.ExecStmt(ctx, tx, stmt2)

	return err
}
