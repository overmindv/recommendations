package mastery

import (
	"context"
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
)

func (r *Retention) inspect(ctx context.Context, actor, goal string, version int64) (reviewView, error) {
	var view reviewView
	err := pgx.BeginTxFunc(ctx, r.baseline.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		var err error
		view, err = r.read(ctx, tx, actor, goal, version, false)

		return err
	})

	return view, err
}

func (r *Retention) read(ctx context.Context, tx pgx.Tx, actor, goal string, version int64, lock bool) (reviewView, error) {
	var view reviewView
	var topics []string
	var active bool
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := pg.SELECT(learnerGoals.Version, learnerGoals.TargetTopics, learnerGoals.WeeklyMinutes, learnerGoals.Active).
		FROM(learnerGoals).
		WHERE(pg.AND(learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))), learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor)))))
	if lock {
		stmt.FOR(pg.UPDATE())
	}
	err := db.QueryRow(ctx, tx, stmt).Scan(&view.plan.GoalVersion, &topics, &view.budget, &active)
	if errors.Is(err, pgx.ErrNoRows) {
		return reviewView{}, learnergoals.ErrNotFound
	}
	if err != nil {
		return reviewView{}, fmt.Errorf("read review goal: %w", err)
	}
	if version != 0 && version != view.plan.GoalVersion {
		return reviewView{}, learnergoals.ErrConflict
	}
	view.budget = min(view.budget, MaxReviewMinutes)
	if !active {
		view.budget = 0
	}
	view.now = r.now().UTC().Truncate(time.Microsecond)
	rows, truncated, err := loadEvidence(ctx, tx, actor, view.now)
	if err != nil {
		return reviewView{}, fmt.Errorf("read review evidence: %w", err)
	}
	view.plan.Truncated = truncated
	scores, _ := summarize(r.baseline.policy, topics, rows, truncated)
	checks, err := readReviewChecks(ctx, tx, actor, goal, view.plan.GoalVersion, view.now)
	if err != nil {
		return reviewView{}, fmt.Errorf("read review checks: %w", err)
	}
	view.plan.Topics = reviewTopics(scores, checks, view.now, r.interval, active)

	return view, nil
}

func reviewTopics(scores []Topic, checks map[string]*ReviewCheck, now time.Time, interval time.Duration, active bool) []TopicReview {
	items := make([]TopicReview, len(scores))
	anchors := make([]planner.RetentionEvidence, len(scores))
	index := make(map[string]int, len(scores))
	for i, row := range scores {
		anchors[i] = planner.RetentionEvidence{
			TopicID:        row.ID,
			LastEvidenceAt: row.LastEvidenceAt,
		}
		index[row.ID] = i
		item := TopicReview{
			TopicID: row.ID,
			Status:  unknownState,
			Check:   checks[row.ID],
		}
		if row.LastEvidenceAt != nil {
			item.Status = "current"
		}
		if item.Check != nil {
			switch {
			case item.Check.Result != nil:
				item.Status = reviewChecked
			case now.Before(item.Check.ExpiresAt):
				item.Status = reviewAssigned
			default:
				item.Status = reviewExpired
			}
		}
		items[i] = item
	}
	if active {
		for _, due := range planner.DueReviews(now, interval, anchors) {
			item := &items[index[due.TopicID]]
			if item.Status != reviewAssigned {
				item.DueAt = new(due.DueAt)
				item.Status = reviewDue
			}
		}
	}

	return items
}

func readReviewChecks(ctx context.Context, tx pgx.Tx, actor, goal string, version int64, now time.Time) (map[string]*ReviewCheck, error) {
	retentionChecks := table.RetentionChecks.FromSchema("").AS("c")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
	o := pg.LATERAL(
		pg.SELECT(
			learningTaskOutcomes.Verdict.AS("verdict"),
			learningTaskOutcomes.GradedAt.AS("graded_at"),
			learningTaskOutcomes.TopicIds.AS("topic_ids"),
			learningTaskOutcomes.TopicWeights.AS("topic_weights"),
			learningTaskOutcomes.TaskVersionID.AS("task_version_id"),
		).
			FROM(learningTaskOutcomes).
			WHERE(
				pg.AND(
					learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(actor))),
					learningTaskOutcomes.TaskID.EQ(retentionChecks.TaskID),
					learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
					learningTaskOutcomes.GradedAt.LT_EQ(pg.TimestampzExp(db.Param(now))),
				),
			).
			ORDER_BY(learningTaskOutcomes.GradedAt.ASC(), learningTaskOutcomes.SubmissionID.ASC()).
			LIMIT(1),
	).
		AS("o")
	stmt := pg.SELECT(
		pg.CAST(retentionChecks.TopicID).AS_TEXT(),
		retentionChecks.DueAt,
		retentionChecks.AssignedAt,
		retentionChecks.ExpiresAt,
		pg.CAST(retentionChecks.TaskID).AS_TEXT(),
		pg.CAST(retentionChecks.TaskVersionID).AS_TEXT(),
		retentionChecks.EstimatedMinutes,
		pg.StringColumn("verdict").From(o),
		pg.TimestampzColumn("graded_at").From(o),
		pg.StringArrayColumn("topic_ids").From(o),
		pg.IntegerArrayColumn("topic_weights").From(o),
	).
		FROM(
			retentionChecks.LEFT_JOIN(
				o,
				pg.AND(
					pg.TimestampzColumn("graded_at").From(o).GT_EQ(retentionChecks.AssignedAt),
					pg.TimestampzColumn("graded_at").From(o).LT(retentionChecks.ExpiresAt),
					pg.StringColumn("task_version_id").From(o).EQ(retentionChecks.TaskVersionID),
					retentionChecks.TopicID.EQ(pg.ANY(pg.StringArrayColumn("topic_ids").From(o))),
				),
			),
		).
		WHERE(
			pg.AND(retentionChecks.GoalID.EQ(pg.StringExp(db.Param(goal))), retentionChecks.GoalVersion.EQ(pg.IntExp(db.Param(version)))),
		)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	checks := make(map[string]*ReviewCheck)
	for rows.Next() {
		var id string
		var c ReviewCheck
		var e evidence
		var verdict *string
		var gradedAt *time.Time
		if err := rows.Scan(&id, &c.DueAt, &c.AssignedAt, &c.ExpiresAt, &c.TaskID, &c.VersionID, &c.Minutes,
			&verdict, &gradedAt, &e.Topics, &e.Weights); err != nil {
			return nil, err
		}
		if verdict != nil && gradedAt != nil {
			i := slices.Index(e.Topics, id)
			if i < 0 {
				return nil, errors.New("retention grade has no assigned topic")
			}
			c.Result = &ReviewResult{
				Verdict:      *verdict,
				GradedAt:     *gradedAt,
				WeightMicros: shares(e)[i],
			}
		}
		checks[id] = &c
	}

	return checks, rows.Err()
}

func saveReviewCheck(ctx context.Context, tx pgx.Tx, goal, topic string, version int64, c ReviewCheck) error {
	// Закрепления старой версии цели больше недоступны. Независимые оценки не удаляются.
	retentionChecks := table.RetentionChecks.FromSchema("")
	stmt := retentionChecks.DELETE().
		WHERE(
			pg.AND(
				retentionChecks.GoalID.EQ(pg.StringExp(db.Param(goal))),
				retentionChecks.GoalVersion.NOT_EQ(pg.IntExp(db.Param(version))),
			),
		)
	if _, err := db.ExecStmt(ctx, tx, stmt); err != nil {
		return fmt.Errorf("retire old review checks: %w", err)
	}
	retentionChecks2 := table.RetentionChecks.FromSchema("")
	stmt2 := retentionChecks2.INSERT(
		retentionChecks2.GoalID,
		retentionChecks2.TopicID,
		retentionChecks2.GoalVersion,
		retentionChecks2.DueAt,
		retentionChecks2.AssignedAt,
		retentionChecks2.ExpiresAt,
		retentionChecks2.TaskID,
		retentionChecks2.TaskVersionID,
		retentionChecks2.EstimatedMinutes,
	).
		VALUES(goal, topic, version, c.DueAt, c.AssignedAt, c.ExpiresAt, c.TaskID, c.VersionID, c.Minutes).
		ON_CONFLICT(retentionChecks2.GoalID, retentionChecks2.TopicID).
		DO_UPDATE(
			pg.SET(
				retentionChecks2.GoalVersion.SET(retentionChecks2.EXCLUDED.GoalVersion),
				retentionChecks2.DueAt.SET(retentionChecks2.EXCLUDED.DueAt),
				retentionChecks2.AssignedAt.SET(retentionChecks2.EXCLUDED.AssignedAt),
				retentionChecks2.ExpiresAt.SET(retentionChecks2.EXCLUDED.ExpiresAt),
				retentionChecks2.TaskID.SET(retentionChecks2.EXCLUDED.TaskID),
				retentionChecks2.TaskVersionID.SET(retentionChecks2.EXCLUDED.TaskVersionID),
				retentionChecks2.EstimatedMinutes.SET(retentionChecks2.EXCLUDED.EstimatedMinutes),
			),
		)
	_, err := db.ExecStmt(ctx, tx, stmt2)
	if err != nil {
		return fmt.Errorf("save review check: %w", err)
	}

	return nil
}
