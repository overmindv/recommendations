package studyplans

import (
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
)

const maxFeedbackPerHour = 64

type FeedbackReceipt struct {
	RequestID     string         `json:"request_id"`
	PlanVersion   int64          `json:"plan_version"`
	Action        FeedbackAction `json:"action"`
	Ordinal       *int           `json:"ordinal,omitempty"`
	WeeklyMinutes *int           `json:"weekly_minutes,omitempty"`
	AcceptedAt    time.Time      `json:"accepted_at"`
}

func (p *Postgres) SubmitFeedback(ctx context.Context, actor, goal string, in Feedback) (FeedbackReceipt, error) {
	if err := in.Validate(actor, goal); err != nil {
		return FeedbackReceipt{}, err
	}
	var receipt FeedbackReceipt
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := learnergoals.LockBudget(ctx, tx, actor); err != nil {
			return err
		}
		// Прием оценок и пересчет тоже берут цель раньше записи в очередь.
		if err := lockPlanGoal(ctx, tx, actor, goal); err != nil {
			return err
		}
		source, err := readSources(ctx, tx, actor, goal)
		if err != nil {
			return err
		}
		receipt, err = readFeedback(ctx, tx, goal, in.RequestID)
		if err == nil {
			if receipt.PlanVersion != in.PlanVersion || receipt.Action != in.Action ||
				!sameFeedbackValue(receipt.Ordinal, in.Ordinal) || !sameFeedbackValue(receipt.WeeklyMinutes, in.WeeklyMinutes) {
				return ErrRequestUsed
			}

			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !source.Active || source.PlanVersion != in.PlanVersion {
			return ErrConflict
		}
		if in.Action != FeedbackResume {
			var limit bool
			studyPlanFeedback := table.StudyPlanFeedback.FromSchema("")
			stmt := pg.SELECT(
				pg.EXISTS(
					pg.SELECT(pg.RawInt("1")).
						FROM(studyPlanFeedback).
						WHERE(
							pg.AND(
								studyPlanFeedback.GoalID.EQ(pg.StringExp(db.Param(goal))),
								studyPlanFeedback.AcceptedAt.GT_EQ(pg.TimestampzExp(pg.BinaryOperator(
									db.StatementTimestamp(),
									pg.INTERVAL(1, pg.HOUR),
									"-",
								))),
							),
						).
						ORDER_BY(studyPlanFeedback.AcceptedAt.DESC()).
						LIMIT(1).OFFSET_e(pg.IntExp(db.Param(maxFeedbackPerHour - 1))),
				),
			)
			err = db.QueryRow(ctx, tx, stmt).Scan(&limit)
			if err != nil {
				return err
			}
			if limit {
				return ErrFeedbackLimit
			}
		}
		if err := applyFeedback(ctx, tx, actor, goal, source, in); err != nil {
			return err
		}
		receipt = FeedbackReceipt{
			RequestID:     in.RequestID,
			PlanVersion:   in.PlanVersion,
			Action:        in.Action,
			Ordinal:       in.Ordinal,
			WeeklyMinutes: in.WeeklyMinutes,
		}

		studyPlanFeedback2 := table.StudyPlanFeedback.FromSchema("")
		stmt2 := studyPlanFeedback2.INSERT(
			studyPlanFeedback2.GoalID,
			studyPlanFeedback2.RequestID,
			studyPlanFeedback2.PlanVersion,
			studyPlanFeedback2.Action,
			studyPlanFeedback2.Ordinal,
			studyPlanFeedback2.WeeklyMinutes,
		).
			VALUES(goal, in.RequestID, in.PlanVersion, in.Action, in.Ordinal, in.WeeklyMinutes).
			RETURNING(studyPlanFeedback2.AcceptedAt)

		return db.QueryRow(ctx, tx, stmt2).Scan(&receipt.AcceptedAt)
	})
	if err != nil {
		return FeedbackReceipt{}, fmt.Errorf("save study plan feedback: %w", err)
	}

	return receipt, nil
}

func readFeedback(ctx context.Context, tx pgx.Tx, goal, request string) (FeedbackReceipt, error) {
	out := FeedbackReceipt{
		RequestID: request,
	}
	studyPlanFeedback := table.StudyPlanFeedback.FromSchema("")
	stmt := pg.SELECT(
		studyPlanFeedback.PlanVersion,
		studyPlanFeedback.Action,
		studyPlanFeedback.Ordinal,
		studyPlanFeedback.WeeklyMinutes,
		studyPlanFeedback.AcceptedAt,
	).
		FROM(studyPlanFeedback).
		WHERE(
			pg.AND(
				studyPlanFeedback.GoalID.EQ(pg.StringExp(db.Param(goal))),
				studyPlanFeedback.RequestID.EQ(pg.StringExp(db.Param(request))),
			),
		)
	err := db.QueryRow(ctx, tx, stmt).
		Scan(&out.PlanVersion, &out.Action, &out.Ordinal, &out.WeeklyMinutes, &out.AcceptedAt)

	return out, err
}

func sameFeedbackValue(a, b *int) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

func applyFeedback(ctx context.Context, tx pgx.Tx, actor, goal string, source Sources, in Feedback) error {
	paused := source.pausedAt
	var budgetVersion int64
	switch in.Action {
	case FeedbackPause:
		if paused != nil {
			return ErrStepBlocked
		}
	case FeedbackResume:
		if paused == nil {
			return ErrStepBlocked
		}
	default:
		if source.PlanVersion >= MaxVersionsPerGoal {
			return ErrLimit
		}
		view, err := readView(ctx, tx, goal, source.PlanVersion, source)
		if err != nil {
			return err
		}
		if view.Stale && (in.Action != FeedbackSetBudget || !source.approvedBudgetChange(view)) {
			return ErrConflict
		}
		if in.Action == FeedbackSetBudget {
			budgetVersion, err = resizeStudyBudget(ctx, tx, actor, goal, source, *in.WeeklyMinutes)
			if err != nil {
				return err
			}
		} else if err := applyStepFeedback(ctx, tx, goal, view, in); err != nil {
			return err
		}
	}

	studyPlanFeedbackState := table.StudyPlanFeedbackState.FromSchema("").AS("s")
	newBudgetVersion := studyPlanFeedbackState.EXCLUDED.BudgetGoalVersion
	budgetChanged := newBudgetVersion.GT(pg.RawInt("0"))
	stmt := studyPlanFeedbackState.INSERT(
		studyPlanFeedbackState.GoalID,
		studyPlanFeedbackState.PausedAt,
		studyPlanFeedbackState.BudgetFromPlan,
		studyPlanFeedbackState.BudgetGoalVersion,
	).
		VALUES(
			goal,
			pg.CASE().
				WHEN(pg.StringExp(db.Param(in.Action)).EQ(pg.RawString("'pause'"))).
				THEN(db.StatementTimestamp()).
				ELSE(pg.CAST(db.Param(paused)).AS_TIMESTAMPZ()),
			pg.CASE().
				WHEN(pg.CAST(db.Param(budgetVersion)).AS_BIGINT().GT(pg.RawInt("0"))).
				THEN(db.Param(in.PlanVersion)).
				ELSE(pg.RawInt("0")),
			budgetVersion,
		).
		ON_CONFLICT(studyPlanFeedbackState.GoalID).
		DO_UPDATE(
			pg.SET(
				studyPlanFeedbackState.Revision.SET(studyPlanFeedbackState.Revision.ADD(pg.RawInt("1"))),
				studyPlanFeedbackState.PausedAt.SET(
					pg.TimestampzExp(
						pg.CASE().
							WHEN(pg.StringExp(db.Param(in.Action)).EQ(pg.RawString("'resume'"))).
							THEN(pg.NULL).
							ELSE(studyPlanFeedbackState.EXCLUDED.PausedAt),
					),
				),
				studyPlanFeedbackState.BudgetFromPlan.SET(
					pg.IntExp(
						pg.CASE().
							WHEN(budgetChanged).
							THEN(studyPlanFeedbackState.EXCLUDED.BudgetFromPlan).
							ELSE(studyPlanFeedbackState.BudgetFromPlan),
					),
				),
				studyPlanFeedbackState.BudgetGoalVersion.SET(
					pg.IntExp(
						pg.CASE().
							WHEN(budgetChanged).
							THEN(newBudgetVersion).
							ELSE(studyPlanFeedbackState.BudgetGoalVersion),
					),
				),
			),
		)
	if _, err := db.ExecStmt(ctx, tx, stmt); err != nil {
		return err
	}
	if in.Action == FeedbackPause {
		studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("")
		stmt2 := studyPlanRebuilds.DELETE().WHERE(studyPlanRebuilds.GoalID.EQ(pg.StringExp(db.Param(goal))))
		_, err := db.ExecStmt(ctx, tx, stmt2)

		return err
	}
	if paused != nil && in.Action != FeedbackResume {
		return nil
	}
	studyPlanRebuilds2 := table.StudyPlanRebuilds.FromSchema("").AS("q")
	stmt3 := studyPlanRebuilds2.INSERT(
		studyPlanRebuilds2.GoalID,
		studyPlanRebuilds2.FirstRequestedAt,
		studyPlanRebuilds2.RequestedAt,
		studyPlanRebuilds2.AvailableAt,
		studyPlanRebuilds2.Priority,
	).
		VALUES(goal, db.StatementTimestamp(), db.StatementTimestamp(), db.StatementTimestamp(), pg.RawBool("TRUE")).
		ON_CONFLICT(studyPlanRebuilds2.GoalID).
		DO_UPDATE(
			pg.SET(
				studyPlanRebuilds2.Revision.SET(studyPlanRebuilds2.Revision.ADD(pg.RawInt("1"))),
				studyPlanRebuilds2.Priority.SET(pg.RawBool("TRUE")),
				studyPlanRebuilds2.RetryAt.SET(pg.RawTimestampz("NULL")),
				studyPlanRebuilds2.RequestedAt.SET(pg.TimestampzExp(pg.GREATEST(
					studyPlanRebuilds2.RequestedAt,
					studyPlanRebuilds2.EXCLUDED.RequestedAt,
				))),
				studyPlanRebuilds2.AvailableAt.SET(pg.TimestampzExp(pg.GREATEST(
					studyPlanRebuilds2.FirstRequestedAt,
					studyPlanRebuilds2.EXCLUDED.AvailableAt,
				))),
			),
		)
	_, err := db.ExecStmt(ctx, tx, stmt3)

	return err
}

func applyStepFeedback(ctx context.Context, tx pgx.Tx, goal string, view View, in Feedback) error {
	ordinal := *in.Ordinal
	if view.NextStep == nil || *view.NextStep != ordinal {
		return ErrStepBlocked
	}
	item := findItem(view, ordinal)
	if item == nil {
		return ErrNotFound
	}
	if in.Action != FeedbackSkip && in.Action != FeedbackNotRelevant {
		return nil
	}
	studyPlanResourceCooldowns := table.StudyPlanResourceCooldowns.FromSchema("").AS("c")
	stmt := studyPlanResourceCooldowns.INSERT(
		studyPlanResourceCooldowns.GoalID,
		studyPlanResourceCooldowns.Kind,
		studyPlanResourceCooldowns.ResourceID,
		studyPlanResourceCooldowns.ExpiresAt,
	).
		VALUES(goal, item.Kind, item.ID, pg.BinaryOperator(db.StatementTimestamp(), pg.INTERVAL(7, pg.DAY), "+")).
		ON_CONFLICT(studyPlanResourceCooldowns.GoalID, studyPlanResourceCooldowns.Kind, studyPlanResourceCooldowns.ResourceID).
		DO_UPDATE(
			pg.SET(
				studyPlanResourceCooldowns.ExpiresAt.SET(
					pg.TimestampzExp(pg.GREATEST(studyPlanResourceCooldowns.ExpiresAt, studyPlanResourceCooldowns.EXCLUDED.ExpiresAt)),
				),
			),
		)
	_, err := db.ExecStmt(ctx, tx, stmt)

	return err
}

func resizeStudyBudget(ctx context.Context, tx pgx.Tx, actor, goal string, source Sources, minutes int) (int64, error) {
	if minutes > source.Budget.AvailableMinutes-source.Budget.ReservedMinutes {
		return 0, ErrBudget
	}
	if minutes == source.Budget.GoalMinutes {
		return 0, nil
	}
	var version int64
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := learnerGoals.UPDATE(learnerGoals.WeeklyMinutes, learnerGoals.Version, learnerGoals.UpdatedAt).
		SET(db.Param(minutes), learnerGoals.Version.ADD(pg.RawInt("1")), db.StatementTimestamp()).
		WHERE(
			pg.AND(
				learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))),
				learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))),
				learnerGoals.Version.EQ(pg.IntExp(db.Param(source.GoalVersion))),
				learnerGoals.Active,
			),
		).
		RETURNING(learnerGoals.Version)
	err := db.QueryRow(ctx, tx, stmt).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrConflict
	}

	return version, err
}
