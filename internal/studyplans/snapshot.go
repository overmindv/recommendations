package studyplans

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
	"github.com/overmindv/recommendations/internal/planner"
	"github.com/overmindv/recommendations/internal/ranking"
)

type calendarDocument struct {
	Timezone       string                    `json:"timezone"`
	WeeklyMinutes  int                       `json:"weekly_minutes"`
	HorizonLimited bool                      `json:"horizon_limited"`
	Weeks          []WeekHeader              `json:"weeks"`
	UnmetOutcomes  []planner.UnmetOutcome    `json:"unmet_outcomes"`
	Suggestions    []planner.ScopeSuggestion `json:"suggestions"`
	Guidance       *Guidance                 `json:"guidance,omitempty"`
}

func saveDraft(ctx context.Context, tx pgx.Tx, goal string, version int64, source Sources, draft Draft, carried []int) error {
	doc, rows, err := prepareDraft(goal, version, source, draft, carried)
	if err != nil {
		return err
	}
	policy, err := json.Marshal(draft.Plan.RankingPolicy)
	if err != nil {
		return err
	}
	cal, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	evidencePolicy, err := json.Marshal(draft.EvidencePolicy)
	if err != nil {
		return err
	}
	studyPlanVersions := table.StudyPlanVersions.FromSchema("")
	stmt := studyPlanVersions.INSERT(
		studyPlanVersions.GoalID,
		studyPlanVersions.Version,
		studyPlanVersions.GoalVersion,
		studyPlanVersions.AvailabilityVersion,
		studyPlanVersions.ReservedMinutes,
		studyPlanVersions.TargetTopics,
		studyPlanVersions.PlannerVersion,
		studyPlanVersions.RankingAlgorithm,
		studyPlanVersions.PolicyVersion,
		studyPlanVersions.RankingPolicy,
		studyPlanVersions.EvidenceWatermark,
		studyPlanVersions.EvidencePolicy,
		studyPlanVersions.Calendar,
		studyPlanVersions.ScopeTopics,
	).
		VALUES(
			goal,
			version,
			source.GoalVersion,
			source.AvailabilityVersion,
			source.Budget.ReservedMinutes,
			source.TargetTopics,
			draft.Plan.Version,
			draft.Plan.RankingAlgorithm,
			draft.Plan.RankingPolicy.Version,
			policy,
			draft.EvidenceWatermark[:],
			evidencePolicy,
			cal,
			pg.COALESCE(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(draft.ScopeTopics)).AS("uuid[]")), pg.RawString("'{}'")),
		)
	_, err = db.ExecStmt(ctx, tx, stmt)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	items := table.StudyPlanItems.FromSchema("")
	count, err := db.CopyFrom(ctx, tx, items, pg.ColumnList{
		items.GoalID, items.PlanVersion, items.Ordinal, items.WeekNumber, items.TopicID, items.ResourceID,
		items.ResourceVersionID, items.Kind, items.Stage, items.EstimatedMinutes, items.Score,
		items.ScoreComponents, items.RequiresChecks, items.Superseded,
	}, pgx.CopyFromRows(rows))
	if err != nil {
		return err
	}
	if count != int64(len(rows)) {
		return errors.New("incomplete study plan items insert")
	}

	return saveExplanations(ctx, tx, goal, version, draft, carried)
}

func prepareDraft(goal string, version int64, source Sources, draft Draft, carried []int) (calendarDocument, [][]any, error) {
	plan := draft.Plan
	budget := source.Budget
	maxMinutes := min(budget.GoalMinutes, max(0, budget.AvailableMinutes-budget.ReservedMinutes))
	if plan.Version != planner.LearningPlanVersion || plan.RankingAlgorithm != ranking.AlgorithmVersion ||
		!plan.RankingPolicy.Valid() || !draft.EvidencePolicy.Valid() || draft.EvidenceWatermark == [32]byte{} || plan.Timezone != budget.Timezone ||
		plan.WeeklyMinutes != maxMinutes || len(plan.Weeks) > planner.MaxLearningWeeks ||
		len(plan.UnmetOutcomes) > ranking.MaxTopics || len(plan.Suggestions) > 2 || len(draft.EvidenceTopics) > ranking.MaxTopics {
		return calendarDocument{}, nil, ErrInvalid
	}
	doc := calendarDocument{
		Timezone:       plan.Timezone,
		WeeklyMinutes:  plan.WeeklyMinutes,
		HorizonLimited: plan.HorizonLimited,
		Weeks:          make([]WeekHeader, 0, len(plan.Weeks)),
		UnmetOutcomes:  plan.UnmetOutcomes,
		Suggestions:    plan.Suggestions,
		Guidance:       draft.Guidance,
	}
	rows := make([][]any, 0, min(planner.MaxLearningItems, len(plan.Weeks)*3))
	var previous string
	for i, week := range plan.Weeks {
		from, fromErr := time.Parse(time.DateOnly, week.From)
		through, throughErr := time.Parse(time.DateOnly, week.Through)
		if fromErr != nil || throughErr != nil || through.Before(from) || through.After(from.AddDate(0, 0, 6)) ||
			week.From <= previous || (budget.Deadline != "" && week.Through > budget.Deadline) ||
			week.CapacityMinutes < 0 || week.CapacityMinutes > learnergoals.MaxWeeklyMinutes ||
			week.PlannedMinutes < 0 || week.PlannedMinutes > week.CapacityMinutes ||
			len(week.Items) > planner.MaxLearningItems-len(rows) {
			return calendarDocument{}, nil, ErrInvalid
		}
		previous = week.Through
		doc.Weeks = append(doc.Weeks, WeekHeader{
			StudyWeek:      week.StudyWeek,
			PlannedMinutes: week.PlannedMinutes,
		})
		minutes, carriedMinutes := 0, 0
		for _, item := range week.Items {
			if !validItem(item) {
				return calendarDocument{}, nil, ErrInvalid
			}
			minutes += item.Minutes
			if _, kept := slices.BinarySearch(carried, len(rows)+1); kept {
				carriedMinutes += item.Minutes
			}
			components, err := json.Marshal(item.Components)
			if err != nil {
				return calendarDocument{}, nil, err
			}
			guards := item.RequiresCheck
			if guards == nil {
				guards = []string{}
			}
			rows = append(rows, []any{
				goal, version, len(rows) + 1, i + 1, item.TopicID, item.ID, item.RevisionID,
				string(item.Kind), string(item.Stage), item.Minutes, item.Score, components, guards, item.Superseded,
			})
		}
		if minutes != week.PlannedMinutes || week.CapacityMinutes > max(maxMinutes, carriedMinutes) {
			return calendarDocument{}, nil, ErrInvalid
		}
	}

	return doc, rows, nil
}

func validItem(item planner.StudyItem) bool {
	if !planner.ValidID(item.TopicID) || !planner.ValidID(item.ID) || !planner.ValidID(item.RevisionID) ||
		item.Minutes < 1 || item.Minutes > ranking.MaxMinutes || item.Score < 0 || item.Score > 50_000_000 ||
		len(item.RequiresCheck) > ranking.MaxTopics || (item.Superseded && item.Stage != planner.StudyCheck) {
		return false
	}
	for _, topic := range item.RequiresCheck {
		if !planner.ValidID(topic) || topic == item.TopicID {
			return false
		}
	}
	switch item.Stage {
	case planner.StudyTheory:
		return item.Kind == ranking.Theory
	case planner.StudyPractice, planner.StudyCheck:
		return item.Kind == ranking.Practice
	default:
		return false
	}
}

func readView(ctx context.Context, tx pgx.Tx, goal string, version int64, source Sources) (View, error) {
	view := View{
		GoalID:  goal,
		Version: version,
		Current: version == source.PlanVersion,
	}
	if view.Current {
		view.PausedAt = source.pausedAt
	}
	var rawPolicy, rawEvidencePolicy, rawCal, watermark []byte
	var reserved int
	var now time.Time
	studyPlanVersions := table.StudyPlanVersions.FromSchema("")
	stmt := pg.SELECT(
		studyPlanVersions.GoalVersion,
		studyPlanVersions.AvailabilityVersion,
		studyPlanVersions.ReservedMinutes,
		studyPlanVersions.TargetTopics,
		studyPlanVersions.PlannerVersion,
		studyPlanVersions.RankingAlgorithm,
		studyPlanVersions.RankingPolicy,
		studyPlanVersions.EvidenceWatermark,
		studyPlanVersions.EvidencePolicy,
		studyPlanVersions.Calendar,
		studyPlanVersions.CreatedAt,
		db.StatementTimestamp(),
		studyPlanVersions.ScopeTopics,
	).
		FROM(studyPlanVersions).
		WHERE(
			pg.AND(studyPlanVersions.GoalID.EQ(pg.StringExp(db.Param(goal))), studyPlanVersions.Version.EQ(pg.IntExp(db.Param(version)))),
		)
	err := db.QueryRow(ctx, tx, stmt).
		Scan(&view.GoalVersion, &view.AvailabilityVersion, &reserved, &view.TargetTopics, &view.PlannerVersion, &view.RankingAlgorithm,
			&rawPolicy, &watermark, &rawEvidencePolicy, &rawCal, &view.CreatedAt, &now, &view.scopeTopics)
	if errors.Is(err, pgx.ErrNoRows) {
		return View{}, ErrNotFound
	}
	if err != nil {
		return View{}, err
	}
	var cal calendarDocument
	if err := json.Unmarshal(rawPolicy, &view.RankingPolicy); err != nil {
		return View{}, fmt.Errorf("decode ranking policy: %w", err)
	}
	if err := json.Unmarshal(rawEvidencePolicy, &view.EvidencePolicy); err != nil {
		return View{}, fmt.Errorf("decode evidence policy: %w", err)
	}
	if err := json.Unmarshal(rawCal, &cal); err != nil {
		return View{}, fmt.Errorf("decode study calendar: %w", err)
	}
	view.Stale = !source.Active || view.GoalVersion != source.GoalVersion || view.AvailabilityVersion != source.AvailabilityVersion ||
		reserved != source.Budget.ReservedMinutes
	view.EvidenceWatermark = hex.EncodeToString(watermark)
	view.Timezone, view.WeeklyMinutes, view.HorizonLimited = cal.Timezone, cal.WeeklyMinutes, cal.HorizonLimited
	view.UnmetOutcomes, view.Suggestions = cal.UnmetOutcomes, cal.Suggestions
	view.Guidance = cal.Guidance
	for _, outcome := range view.UnmetOutcomes {
		if outcome.Reason == "missing_resource" {
			view.CoverageGaps = append(view.CoverageGaps, outcome)
		}
	}
	view.Weeks = make([]Week, len(cal.Weeks))
	for i, week := range cal.Weeks {
		view.Weeks[i] = Week{
			WeekHeader: week,
			Items:      []Item{},
		}
	}
	if err := readItems(ctx, tx, source.actor, &view); err != nil {
		return View{}, err
	}
	if source.feedbackRevision > 0 {
		if err := readSkippedSteps(ctx, tx, &view); err != nil {
			return View{}, err
		}
	}
	if err := describeProgress(ctx, tx, source.actor, &view, now); err != nil {
		return View{}, err
	}

	return view, nil
}

func readSkippedSteps(ctx context.Context, tx pgx.Tx, view *View) error {
	studyPlanFeedback := table.StudyPlanFeedback.FromSchema("")
	stmt := pg.SELECT(studyPlanFeedback.Ordinal).
		FROM(studyPlanFeedback).
		WHERE(
			pg.AND(
				studyPlanFeedback.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
				studyPlanFeedback.PlanVersion.EQ(pg.IntExp(db.Param(view.Version))),
				studyPlanFeedback.Action.EQ(pg.RawString("'skip'")),
			),
		)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ordinal int
		if err := rows.Scan(&ordinal); err != nil {
			return err
		}
		item := findItem(*view, ordinal)
		if item == nil {
			return ErrInvalid
		}
		item.Skipped = true
	}

	return rows.Err()
}

func readItems(ctx context.Context, tx pgx.Tx, actor string, view *View) error {
	studyPlanItems := table.StudyPlanItems.FromSchema("").AS("i")
	studyPlanActivity := table.StudyPlanActivity.FromSchema("").AS("a")
	studyPlanAssessments := table.StudyPlanAssessments.FromSchema("").AS("p")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
	proof := pg.LATERAL(
		pg.SELECT(
			learningTaskOutcomes.SubmissionID.AS("submission_id"),
			learningTaskOutcomes.EventID.AS("event_id"),
			learningTaskOutcomes.CorrectionVersion.AS("correction_version"),
			learningTaskOutcomes.GradedAt.AS("graded_at"),
			learningTaskOutcomes.Verdict.AS("verdict"),
			learningTaskOutcomes.TaskVersionID.AS("task_version_id"),
			learningTaskOutcomes.TopicIds.AS("topic_ids"),
		).
			FROM(learningTaskOutcomes).
			WHERE(
				pg.AND(
					studyPlanAssessments.SubmissionID.IS_NOT_NULL(),
					learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(actor))),
					learningTaskOutcomes.TaskID.EQ(studyPlanItems.ResourceID),
					learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
					learningTaskOutcomes.GradedAt.LT_EQ(db.StatementTimestamp()),
				),
			).
			ORDER_BY(learningTaskOutcomes.GradedAt.ASC(), learningTaskOutcomes.SubmissionID.ASC()).
			LIMIT(1),
	).
		AS("proof")
	valid := pg.LATERAL(
		pg.SELECT(
			pg.OR(
				studyPlanItems.Superseded,
				pg.AND(
					studyPlanAssessments.EventID.EQ(pg.StringColumn("event_id").From(proof)),
					studyPlanAssessments.CorrectionVersion.EQ(pg.IntegerColumn("correction_version").From(proof)),
				),
			).
				AS("current"),
		),
	).
		AS("valid")
	stmt := pg.SELECT(
		studyPlanItems.Ordinal,
		studyPlanItems.WeekNumber,
		pg.CAST(studyPlanItems.TopicID).AS_TEXT(),
		pg.CAST(studyPlanItems.ResourceID).AS_TEXT(),
		pg.CAST(studyPlanItems.ResourceVersionID).AS_TEXT(),
		studyPlanItems.Kind,
		studyPlanItems.Stage,
		studyPlanItems.EstimatedMinutes,
		studyPlanItems.Score,
		studyPlanItems.ScoreComponents,
		studyPlanItems.RequiresChecks,
		studyPlanItems.Superseded,
		pg.COALESCE(studyPlanActivity.StartedAt, studyPlanActivity.CompletedAt),
		studyPlanActivity.CompletedAt,
		pg.COALESCE(studyPlanItems.EvidenceSince, pg.CAST(db.Param(view.CreatedAt)).AS_TIMESTAMPZ()),
		studyPlanAssessments.Ordinal.IS_NOT_NULL(),
		pg.CASE().WHEN(pg.BoolColumn("current").From(valid)).THEN(pg.StringColumn("verdict").From(proof)),
		pg.CASE().WHEN(pg.BoolColumn("current").From(valid)).THEN(pg.TimestampzColumn("graded_at").From(proof)),
	).
		FROM(
			studyPlanItems.LEFT_JOIN(
				studyPlanActivity,
				studyPlanItems.GoalID.EQ(studyPlanActivity.GoalID).
					AND(studyPlanItems.PlanVersion.EQ(studyPlanActivity.PlanVersion)).
					AND(studyPlanItems.Ordinal.EQ(studyPlanActivity.Ordinal)),
			).
				LEFT_JOIN(
					studyPlanAssessments,
					studyPlanItems.GoalID.EQ(studyPlanAssessments.GoalID).
						AND(studyPlanItems.PlanVersion.EQ(studyPlanAssessments.PlanVersion)).
						AND(studyPlanItems.Ordinal.EQ(studyPlanAssessments.Ordinal)),
				).
				LEFT_JOIN(
					proof,
					pg.AND(
						pg.StringColumn("submission_id").From(proof).EQ(studyPlanAssessments.SubmissionID),
						pg.StringColumn("task_version_id").From(proof).EQ(studyPlanItems.ResourceVersionID),
						studyPlanItems.TopicID.EQ(pg.ANY(pg.StringArrayColumn("topic_ids").From(proof))),
						pg.TimestampzColumn("graded_at").From(proof).
							GT_EQ(
								pg.TimestampzExp(pg.COALESCE(studyPlanItems.EvidenceSince, pg.CAST(db.Param(view.CreatedAt)).AS_TIMESTAMPZ())),
							),
					),
				).
				CROSS_JOIN(valid),
		).
		WHERE(
			pg.AND(
				studyPlanItems.GoalID.EQ(pg.StringExp(db.Param(view.GoalID))),
				studyPlanItems.PlanVersion.EQ(pg.IntExp(db.Param(view.Version))),
			),
		).
		ORDER_BY(studyPlanItems.Ordinal.ASC())
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item Item
		var week int
		var rawScore []byte
		var verdict *string
		var gradedAt *time.Time
		if err := rows.Scan(&item.Ordinal, &week, &item.TopicID, &item.ID, &item.RevisionID, &item.Kind, &item.Stage,
			&item.Minutes, &item.Score, &rawScore, &item.RequiresCheck, &item.Superseded, &item.ActivityStarted, &item.ActivityDone,
			&item.evidenceSince, &item.hasReceipt, &verdict, &gradedAt); err != nil {
			return err
		}
		if week < 1 || week > len(view.Weeks) {
			return errors.New("study item has no week")
		}
		if err := json.Unmarshal(rawScore, &item.Components); err != nil {
			return err
		}
		if verdict != nil && gradedAt != nil {
			item.Assessment = &Assessment{
				Verdict:  *verdict,
				GradedAt: *gradedAt,
			}
		}
		view.Weeks[week-1].Items = append(view.Weeks[week-1].Items, item)
	}

	return rows.Err()
}
