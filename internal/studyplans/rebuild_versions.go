package studyplans

import (
	"context"
	"errors"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
	"github.com/overmindv/recommendations/internal/ranking"
)

type protectedStep struct {
	item    Item
	from    string
	through string
}

func observeNextCheck(ctx context.Context, tx pgx.Tx, actor string, view *View) error {
	if view.NextStep == nil {
		return nil
	}
	item := findItem(*view, *view.NextStep)
	if item == nil || item.Stage != planner.StudyCheck || item.Assessment != nil {
		return nil
	}
	var grade Assessment
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
	first := pg.SELECT(
		learningTaskOutcomes.SubmissionID.AS("submission_id"),
		learningTaskOutcomes.EventID.AS("event_id"),
		learningTaskOutcomes.CorrectionVersion.AS("correction_version"),
		learningTaskOutcomes.Verdict.AS("verdict"),
		learningTaskOutcomes.GradedAt.AS("graded_at"),
		learningTaskOutcomes.TaskVersionID.AS("task_version_id"),
		learningTaskOutcomes.TopicIds.AS("topic_ids"),
	).
		FROM(learningTaskOutcomes).
		WHERE(
			pg.AND(
				learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(actor))),
				learningTaskOutcomes.TaskID.EQ(pg.StringExp(db.Param(item.ID))),
				learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
				learningTaskOutcomes.GradedAt.LT_EQ(db.StatementTimestamp()),
			),
		).
		ORDER_BY(learningTaskOutcomes.GradedAt.ASC(), learningTaskOutcomes.SubmissionID.ASC()).
		LIMIT(1).AsTable("first")
	stmt := pg.SELECT(pg.StringColumn("verdict").From(first), pg.TimestampzColumn("graded_at").From(first)).
		FROM(first).
		WHERE(
			pg.AND(
				pg.StringColumn("task_version_id").From(first).EQ(pg.StringExp(db.Param(item.RevisionID))),
				pg.StringExp(db.Param(item.TopicID)).EQ(pg.ANY(pg.StringArrayColumn("topic_ids").From(first))),
				pg.TimestampzColumn("graded_at").From(first).GT_EQ(pg.TimestampzExp(db.Param(item.evidenceSince))),
			),
		)
	err := db.QueryRow(ctx, tx, stmt).Scan(&grade.Verdict, &grade.GradedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	item.Assessment, item.observedGrade = &grade, true

	return nil
}

func protectedSteps(view View) []protectedStep {
	var steps []protectedStep
	for _, week := range view.Weeks {
		for _, item := range week.Items {
			if item.Skipped {
				continue
			}
			if item.ActivityStarted != nil || item.ActivityDone != nil || item.hasReceipt || item.observedGrade {
				steps = append(steps, protectedStep{
					item:    item,
					from:    week.From,
					through: week.Through,
				})
			}
		}
	}

	return steps
}

func sameProtected(a, b View) bool {
	return slices.EqualFunc(protectedSteps(a), protectedSteps(b), func(a, b protectedStep) bool {
		left, right := a.item, b.item

		return left.Ordinal == right.Ordinal && left.hasReceipt == right.hasReceipt && left.observedGrade == right.observedGrade &&
			equalTimes(left.ActivityStarted, right.ActivityStarted) && equalTimes(left.ActivityDone, right.ActivityDone) &&
			equalAssessments(left.Assessment, right.Assessment)
	})
}

func equalTimes(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.Equal(*b)
}

func equalAssessments(a, b *Assessment) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.Verdict == b.Verdict && a.GradedAt.Equal(b.GradedAt)
}

type itemDestination struct {
	item    planner.StudyItem
	ordinal int
	from    string
	through string
}

func carryOrdinals(before View, after planner.LearningPlan) ([]int, []int, error) {
	kept := protectedSteps(before)
	if len(kept) == 0 {
		return nil, nil, nil
	}
	destinations := make(map[ranking.ResourceKey]itemDestination, len(kept))
	var ordinal int
	for _, week := range after.Weeks {
		for _, item := range week.Items {
			if ordinal == planner.MaxLearningItems {
				return nil, nil, ErrInvalid
			}
			ordinal++
			destinations[item.ResourceKey] = itemDestination{
				item:    item,
				ordinal: ordinal,
				from:    week.From,
				through: week.Through,
			}
		}
	}
	oldOrd, newOrd := make([]int, 0, len(kept)), make([]int, 0, len(kept))
	var last int
	for _, saved := range kept {
		target, exists := destinations[saved.item.ResourceKey]
		canSupersede := saved.item.Assessment != nil && saved.item.Assessment.Verdict != acceptedVerdict
		if !exists || target.ordinal <= last || saved.from != target.from || saved.through != target.through ||
			saved.item.Ranked != target.item.Ranked || saved.item.Stage != target.item.Stage ||
			(saved.item.Superseded && !target.item.Superseded) ||
			(!saved.item.Superseded && target.item.Superseded && !canSupersede) ||
			!slices.Equal(saved.item.RequiresCheck, target.item.RequiresCheck) {
			return nil, nil, ErrStepBlocked
		}
		oldOrd, newOrd = append(oldOrd, saved.item.Ordinal), append(newOrd, target.ordinal)
		last = target.ordinal
	}

	return oldOrd, newOrd, nil
}

func saveRebuiltVersion(ctx context.Context, tx pgx.Tx, source Sources, view View, draft Draft) error {
	if view.Version >= MaxVersionsPerGoal {
		return ErrLimit
	}
	if draft.Plan.RankingPolicy != view.RankingPolicy || draft.EvidencePolicy != view.EvidencePolicy {
		return ErrStaleRebuild
	}
	oldOrd, newOrd, err := carryOrdinals(view, draft.Plan)
	if err != nil {
		return err
	}
	version := view.Version + 1
	if draftErr := saveDraft(ctx, tx, view.GoalID, version, source, draft, newOrd); draftErr != nil {
		return draftErr
	}
	if len(oldOrd) != 0 {
		if carryErr := carryProgress(ctx, tx, view, version, oldOrd, newOrd); carryErr != nil {
			return carryErr
		}
		for i, step := range protectedSteps(view) {
			if step.item.observedGrade {
				item := step.item
				item.Ordinal = newOrd[i]
				target := View{
					GoalID:  view.GoalID,
					Version: version,
				}
				if assessErr := recordAssessment(ctx, tx, source.actor, target, item); assessErr != nil {
					return assessErr
				}
			}
		}
	}
	studyPlanHeads := table.StudyPlanHeads.FromSchema("")
	stmt := studyPlanHeads.UPDATE(studyPlanHeads.Version).
		SET(db.Param(version)).
		WHERE(
			pg.AND(
				studyPlanHeads.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
				studyPlanHeads.Version.EQ(pg.IntExp(db.Param(view.Version))),
			),
		)
	tag, err := db.ExecStmt(ctx, tx, stmt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}

	return nil
}

func carryProgress(ctx context.Context, tx pgx.Tx, view View, version int64, oldOrd, newOrd []int) error {
	batch := &pgx.Batch{}
	target := table.StudyPlanItems.FromSchema("").AS("target")
	pairs := pg.LATERAL(
		pg.SELECT(
			pg.Func("unnest", pg.CAST(db.Param(oldOrd)).AS_INTEGER_ARRAY()).AS("previous"),
			pg.Func("unnest", pg.CAST(db.Param(newOrd)).AS_INTEGER_ARRAY()).AS("current"),
		),
	).
		AS("pairs")
	source := table.StudyPlanItems.FromSchema("").AS("source")
	stmt := target.UPDATE(target.EvidenceSince).
		SET(pg.COALESCE(source.EvidenceSince, pg.CAST(db.Param(view.CreatedAt)).AS_TIMESTAMPZ())).
		FROM(
			pairs.INNER_JOIN(
				source,
				pg.AND(
					source.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
					source.PlanVersion.EQ(pg.IntExp(db.Param(view.Version))),
					source.Ordinal.EQ(pg.IntegerColumn("previous").From(pairs)),
				),
			),
		).
		WHERE(
			pg.AND(
				target.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
				target.PlanVersion.EQ(pg.IntExp(db.Param(version))),
				target.Ordinal.EQ(pg.IntegerColumn("current").From(pairs)),
			),
		)
	db.Queue(batch, stmt)
	studyPlanActivity := table.StudyPlanActivity.FromSchema("")
	pairs2 := pg.LATERAL(
		pg.SELECT(
			pg.Func("unnest", pg.CAST(db.Param(oldOrd)).AS_INTEGER_ARRAY()).AS("previous"),
			pg.Func("unnest", pg.CAST(db.Param(newOrd)).AS_INTEGER_ARRAY()).AS("current"),
		),
	).
		AS("pairs")
	studyPlanActivity2 := table.StudyPlanActivity.FromSchema("").AS("a")
	stmt2 := studyPlanActivity.INSERT(
		studyPlanActivity.GoalID,
		studyPlanActivity.PlanVersion,
		studyPlanActivity.Ordinal,
		studyPlanActivity.StartedAt,
		studyPlanActivity.CompletedAt,
	).
		QUERY(
			pg.SELECT(
				db.Param(view.GoalID),
				db.Param(version),
				pg.IntegerColumn("current").From(pairs2),
				studyPlanActivity2.StartedAt,
				studyPlanActivity2.CompletedAt,
			).
				FROM(
					pairs2.INNER_JOIN(
						studyPlanActivity2,
						pg.AND(
							studyPlanActivity2.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
							studyPlanActivity2.PlanVersion.EQ(pg.IntExp(db.Param(view.Version))),
							studyPlanActivity2.Ordinal.EQ(pg.IntegerColumn("previous").From(pairs2)),
						),
					),
				),
		)
	db.Queue(batch, stmt2)
	studyPlanAssessments := table.StudyPlanAssessments.FromSchema("")
	pairs3 := pg.LATERAL(
		pg.SELECT(
			pg.Func("unnest", pg.CAST(db.Param(oldOrd)).AS_INTEGER_ARRAY()).AS("previous"),
			pg.Func("unnest", pg.CAST(db.Param(newOrd)).AS_INTEGER_ARRAY()).AS("current"),
		),
	).
		AS("pairs")
	studyPlanAssessments2 := table.StudyPlanAssessments.FromSchema("").AS("a")
	stmt3 := studyPlanAssessments.INSERT(
		studyPlanAssessments.GoalID,
		studyPlanAssessments.PlanVersion,
		studyPlanAssessments.Ordinal,
		studyPlanAssessments.SubmissionID,
		studyPlanAssessments.EventID,
		studyPlanAssessments.CorrectionVersion,
		studyPlanAssessments.Verdict,
		studyPlanAssessments.GradedAt,
	).
		QUERY(
			pg.SELECT(
				db.Param(view.GoalID),
				db.Param(version),
				pg.IntegerColumn("current").From(pairs3),
				studyPlanAssessments2.SubmissionID,
				studyPlanAssessments2.EventID,
				studyPlanAssessments2.CorrectionVersion,
				studyPlanAssessments2.Verdict,
				studyPlanAssessments2.GradedAt,
			).
				FROM(
					pairs3.INNER_JOIN(
						studyPlanAssessments2,
						pg.AND(
							studyPlanAssessments2.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
							studyPlanAssessments2.PlanVersion.EQ(pg.IntExp(db.Param(view.Version))),
							studyPlanAssessments2.Ordinal.EQ(pg.IntegerColumn("previous").From(pairs3)),
						),
					),
				),
		)
	db.Queue(batch, stmt3)
	studyPlanExplanations := table.StudyPlanExplanations.FromSchema("")
	pairs4 := pg.LATERAL(
		pg.SELECT(
			pg.Func("unnest", pg.CAST(db.Param(oldOrd)).AS_INTEGER_ARRAY()).AS("previous"),
			pg.Func("unnest", pg.CAST(db.Param(newOrd)).AS_INTEGER_ARRAY()).AS("current"),
		),
	).
		AS("pairs")
	studyPlanExplanations2 := table.StudyPlanExplanations.FromSchema("").AS("e")
	stmt4 := studyPlanExplanations.INSERT(
		studyPlanExplanations.GoalID,
		studyPlanExplanations.PlanVersion,
		studyPlanExplanations.Ordinal,
		studyPlanExplanations.Details,
	).
		QUERY(
			pg.SELECT(
				db.Param(view.GoalID),
				db.Param(version),
				pg.IntegerColumn("current").From(pairs4),
				studyPlanExplanations2.Details,
			).
				FROM(
					pairs4.INNER_JOIN(
						studyPlanExplanations2,
						pg.AND(
							studyPlanExplanations2.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
							studyPlanExplanations2.PlanVersion.EQ(pg.IntExp(db.Param(view.Version))),
							studyPlanExplanations2.Ordinal.EQ(pg.IntegerColumn("previous").From(pairs4)),
						),
					),
				),
		)
	db.Queue(batch, stmt4)

	return tx.SendBatch(ctx, batch).Close()
}
