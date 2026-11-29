package queue

import (
	"context"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

func Request(ctx context.Context, tx pgx.Tx, learners []string) error {
	return request(ctx, tx, learners, true)
}

func RequestReplay(ctx context.Context, tx pgx.Tx, goals []string, allowNew bool) error {
	if len(goals) == 0 {
		return nil
	}
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := pg.SELECT(pg.CAST(learnerGoals.UserID).AS_TEXT()).
		DISTINCT().
		FROM(learnerGoals).
		WHERE(learnerGoals.ID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(goals)).AS("uuid[]")))))
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return err
	}
	learners, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}

	return request(ctx, tx, learners, allowNew)
}

func request(ctx context.Context, tx pgx.Tx, learners []string, allowNew bool) error {
	if len(learners) == 0 {
		return nil
	}
	goalCompletionChecks := table.GoalCompletionChecks.FromSchema("").AS("q")
	input := pg.LATERAL(pg.SELECT(pg.Func(
		"unnest",
		pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(learners)).AS("uuid[]")),
	).AS("id"))).
		AS("input")
	wanted := pg.SELECT(pg.StringColumn("id").From(input).AS("id")).DISTINCT().FROM(input).AsTable("wanted")
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	studyPlanHeads := table.StudyPlanHeads.FromSchema("").AS("h")
	goalCompletionState := table.GoalCompletionState.FromSchema("").AS("s")
	stmt := goalCompletionChecks.INSERT(goalCompletionChecks.LearnerID).
		QUERY(
			pg.SELECT(pg.StringColumn("id").From(wanted)).
				FROM(wanted).
				WHERE(
					pg.OR(
						pg.AND(
							pg.BoolExp(db.Param(allowNew)),
							pg.EXISTS(
								pg.SELECT(pg.RawInt("1")).
									FROM(learnerGoals.INNER_JOIN(studyPlanHeads, studyPlanHeads.GoalID.EQ(learnerGoals.ID))).
									WHERE(learnerGoals.UserID.EQ(pg.StringColumn("id").From(wanted)).AND(learnerGoals.Active)),
							),
						),
						pg.EXISTS(
							pg.SELECT(pg.RawInt("1")).
								FROM(goalCompletionState).
								WHERE(
									pg.AND(goalCompletionState.LearnerID.EQ(pg.StringColumn("id").From(wanted)), goalCompletionState.Verified),
								),
						),
					),
				).
				ORDER_BY(pg.StringColumn("id").From(wanted).ASC()),
		).
		ON_CONFLICT(goalCompletionChecks.LearnerID).
		DO_UPDATE(
			pg.SET(
				goalCompletionChecks.Token.SET(goalCompletionChecks.EXCLUDED.Token),
				goalCompletionChecks.ReadyAt.SET(pg.TimestampzExp(pg.LEAST(
					goalCompletionChecks.ReadyAt,
					goalCompletionChecks.EXCLUDED.ReadyAt,
				))),
			),
		)
	_, err := db.ExecStmt(ctx, tx, stmt)

	return err
}
