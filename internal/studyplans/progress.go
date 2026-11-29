package studyplans

import (
	"context"
	"fmt"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
	"github.com/overmindv/recommendations/internal/mastery"
	"github.com/overmindv/recommendations/internal/planner"
)

const (
	acceptedVerdict    = "accepted"
	sufficientEvidence = "sufficient_for_policy"
	failedCheck        = "check_failed"
)

type progressAction uint8

const (
	startActivity progressAction = iota
	completeActivity
	assessActivity
)

func (p *Postgres) StartActivity(ctx context.Context, actor, goal string, version int64, ordinal int) (View, error) {
	return p.updateProgress(ctx, actor, goal, version, ordinal, startActivity)
}

func (p *Postgres) CompleteActivity(ctx context.Context, actor, goal string, version int64, ordinal int) (View, error) {
	return p.updateProgress(ctx, actor, goal, version, ordinal, completeActivity)
}

func (p *Postgres) Assess(ctx context.Context, actor, goal string, version int64, ordinal int) (View, error) {
	return p.updateProgress(ctx, actor, goal, version, ordinal, assessActivity)
}

func (p *Postgres) updateProgress(ctx context.Context, actor, goal string, version int64, ordinal int, action progressAction) (View, error) {
	if !planner.ValidID(actor) || !planner.ValidID(goal) || version < 1 || ordinal < 1 || ordinal > planner.MaxLearningItems {
		return View{}, ErrInvalid
	}
	var result View
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := learnergoals.LockBudget(ctx, tx, actor); err != nil {
			return err
		}
		source, err := readSources(ctx, tx, actor, goal)
		if err != nil {
			return err
		}
		if version != source.PlanVersion {
			return ErrConflict
		}
		result, err = readView(ctx, tx, goal, version, source)
		if err != nil {
			return err
		}
		if result.Stale {
			return ErrConflict
		}
		item := findItem(result, ordinal)
		if item == nil {
			return ErrNotFound
		}
		if item.Superseded || item.Skipped {
			return ErrStepBlocked
		}
		check := item.Stage == planner.StudyCheck
		if (action == assessActivity && !check) || (action == completeActivity && check) {
			return ErrStepBlocked
		}
		if (action == assessActivity && item.Assessment != nil) || (action == completeActivity && item.ActivityDone != nil) ||
			(action == startActivity && (item.ActivityStarted != nil || item.Assessment != nil)) {
			return nil
		}
		if result.NextStep == nil || *result.NextStep != ordinal {
			return ErrStepBlocked
		}
		switch action {
		case assessActivity:
			if assessmentErr := recordAssessment(ctx, tx, actor, result, *item); assessmentErr != nil {
				return assessmentErr
			}
		case startActivity, completeActivity:
			studyPlanActivity := table.StudyPlanActivity.FromSchema("").AS("a")
			stmt := studyPlanActivity.INSERT(
				studyPlanActivity.GoalID,
				studyPlanActivity.PlanVersion,
				studyPlanActivity.Ordinal,
				studyPlanActivity.StartedAt,
				studyPlanActivity.CompletedAt,
			).
				VALUES(
					goal,
					version,
					ordinal,
					db.StatementTimestamp(),
					pg.CASE().WHEN(pg.CAST(db.Param(action == completeActivity)).AS_BOOL()).THEN(db.StatementTimestamp()),
				).
				ON_CONFLICT(studyPlanActivity.GoalID, studyPlanActivity.PlanVersion, studyPlanActivity.Ordinal).
				DO_UPDATE(
					pg.SET(
						studyPlanActivity.StartedAt.SET(
							pg.TimestampzExp(
								pg.COALESCE(studyPlanActivity.StartedAt, studyPlanActivity.CompletedAt, studyPlanActivity.EXCLUDED.StartedAt),
							),
						),
						studyPlanActivity.CompletedAt.SET(
							pg.TimestampzExp(
								pg.COALESCE(
									studyPlanActivity.CompletedAt,
									pg.CASE().
										WHEN(studyPlanActivity.EXCLUDED.CompletedAt.IS_NOT_NULL()).
										THEN(pg.GREATEST(studyPlanActivity.StartedAt, studyPlanActivity.EXCLUDED.CompletedAt)),
								),
							),
						),
					),
				)
			if _, activityErr := db.ExecStmt(ctx, tx, stmt); activityErr != nil {
				return activityErr
			}
		}
		result, err = readView(ctx, tx, goal, version, source)

		return err
	})
	if err != nil {
		return View{}, fmt.Errorf("save study progress: %w", err)
	}

	return result, nil
}

func recordAssessment(ctx context.Context, tx pgx.Tx, actor string, view View, item Item) error {
	studyPlanAssessments := table.StudyPlanAssessments.FromSchema("")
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
	stmt := studyPlanAssessments.INSERT(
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
				db.Param(view.Version),
				db.Param(item.Ordinal),
				pg.StringColumn("submission_id").From(first),
				pg.StringColumn("event_id").From(first),
				pg.IntegerColumn("correction_version").From(first),
				pg.StringColumn("verdict").From(first),
				pg.TimestampzColumn("graded_at").From(first),
			).
				FROM(first).
				WHERE(
					pg.AND(
						pg.StringColumn("task_version_id").From(first).EQ(pg.StringExp(db.Param(item.RevisionID))),
						pg.StringExp(db.Param(item.TopicID)).EQ(pg.ANY(pg.StringArrayColumn("topic_ids").From(first))),
						pg.TimestampzColumn("graded_at").From(first).GT_EQ(pg.TimestampzExp(db.Param(item.evidenceSince))),
					),
				),
		).
		ON_CONFLICT(studyPlanAssessments.GoalID, studyPlanAssessments.PlanVersion, studyPlanAssessments.Ordinal).
		DO_UPDATE(
			pg.SET(
				studyPlanAssessments.SubmissionID.SET(studyPlanAssessments.EXCLUDED.SubmissionID),
				studyPlanAssessments.EventID.SET(studyPlanAssessments.EXCLUDED.EventID),
				studyPlanAssessments.CorrectionVersion.SET(studyPlanAssessments.EXCLUDED.CorrectionVersion),
				studyPlanAssessments.Verdict.SET(studyPlanAssessments.EXCLUDED.Verdict),
				studyPlanAssessments.GradedAt.SET(studyPlanAssessments.EXCLUDED.GradedAt),
			),
		)
	tag, err := db.ExecStmt(ctx, tx, stmt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrPending
	}

	return nil
}

func findItem(view View, ordinal int) *Item {
	for i := range view.Weeks {
		if index := slices.IndexFunc(view.Weeks[i].Items, func(item Item) bool { return ordinal == item.Ordinal }); index >= 0 {
			return &view.Weeks[i].Items[index]
		}
	}

	return nil
}

func describeProgress(ctx context.Context, tx pgx.Tx, actor string, view *View, now time.Time) error {
	if !view.Current || view.Stale {
		view.BlockedReason = "stale_plan"

		return nil
	}
	accepted := make(map[string]bool)
	goalPrerequisites := make(map[string]bool)
	goalChecksPassed := !slices.ContainsFunc(view.UnmetOutcomes, func(outcome planner.UnmetOutcome) bool {
		return slices.Contains(view.TargetTopics, outcome.TopicID)
	})
	var pending []*Item
	for _, week := range view.Weeks {
		for i := range week.Items {
			item := &week.Items[i]
			target := slices.Contains(view.TargetTopics, item.TopicID)
			if target {
				for _, prerequisite := range item.RequiresCheck {
					goalPrerequisites[prerequisite] = true
				}
			}
			if item.Stage == planner.StudyCheck {
				passed := item.Assessment != nil && item.Assessment.Verdict == acceptedVerdict
				accepted[item.TopicID] = accepted[item.TopicID] || passed
				if item.Superseded {
					continue
				}
				if !passed && target {
					goalChecksPassed = false
				}
				if !passed {
					pending = append(pending, item)
				}
			} else if item.ActivityDone == nil {
				pending = append(pending, item)
			}
		}
	}

	var topics []string
	for id := range goalPrerequisites {
		if !accepted[id] {
			goalChecksPassed = false

			break
		}
	}
	if goalChecksPassed {
		topics = append(topics, view.TargetTopics...)
		for id := range goalPrerequisites {
			topics = append(topics, id)
		}
	}
	if len(pending) != 0 && len(pending[0].RequiresCheck) != 0 {
		for _, item := range pending {
			for _, target := range item.RequiresCheck {
				if accepted[target] {
					topics = append(topics, target)
				}
			}
		}
	}
	slices.Sort(topics)
	topics = slices.Compact(topics)
	verified := make(map[string]int, len(topics))
	if len(topics) != 0 {
		evidence, err := mastery.ReadPlanningEvidence(ctx, tx, actor, topics, view.EvidencePolicy, now)
		if err != nil {
			return fmt.Errorf("read current study evidence: %w", err)
		}
		for _, topic := range evidence.Topics {
			if topic.ScoreBPS != nil && topic.Uncertainty == sufficientEvidence {
				verified[topic.ID] = *topic.ScoreBPS
			}
		}
	}
	view.GoalDemonstrated = goalChecksPassed
	for _, target := range view.TargetTopics {
		if verified[target] < view.RankingPolicy.TargetBPS {
			view.GoalDemonstrated = false
		}
	}
	for id := range goalPrerequisites {
		if verified[id] < view.RankingPolicy.PrerequisiteMinBPS {
			view.GoalDemonstrated = false
		}
	}
	if view.PausedAt != nil {
		view.BlockedReason = planPaused

		return nil
	}
	if len(pending) == 0 {
		return nil
	}
	next := pending[0]
	if next.Skipped {
		view.BlockedReason = planReplanning

		return nil
	}
	if next.Assessment != nil && next.Assessment.Verdict != acceptedVerdict {
		view.BlockedReason = failedCheck

		return nil
	}
	passes := func(topic string) bool {
		return accepted[topic] && verified[topic] >= view.RankingPolicy.PrerequisiteMinBPS
	}
	if slices.ContainsFunc(next.RequiresCheck, func(topic string) bool { return !passes(topic) }) {
		if repair := prerequisiteRepair(pending, passes); repair != nil {
			if repair.Skipped {
				view.BlockedReason = planReplanning
			} else {
				view.NextStep = new(repair.Ordinal)
			}
		} else {
			view.BlockedReason = "unverified_prerequisite"
		}

		return nil
	}
	view.NextStep = new(next.Ordinal)

	return nil
}

func prerequisiteRepair(pending []*Item, passes func(string) bool) *Item {
	needed := make(map[string]bool)
	for _, topic := range pending[0].RequiresCheck {
		needed[topic] = !passes(topic)
	}
	for {
		expanded := false
		for _, item := range pending[1:] {
			if !needed[item.TopicID] {
				continue
			}
			for _, topic := range item.RequiresCheck {
				if !passes(topic) && !needed[topic] {
					needed[topic], expanded = true, true
				}
			}
		}
		if !expanded {
			break
		}
	}
	for _, item := range pending[1:] {
		if needed[item.TopicID] && item.Assessment == nil &&
			!slices.ContainsFunc(item.RequiresCheck, func(topic string) bool { return !passes(topic) }) {
			return item
		}
	}

	return nil
}
