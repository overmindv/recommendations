package mastery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
	"github.com/overmindv/recommendations/internal/planner"
)

var ErrPolicyConflict = errors.New("mastery policy revision already has different settings")

type Postgres struct {
	pool   *pgxpool.Pool
	policy Policy
}

func NewPostgres(ctx context.Context, pool *pgxpool.Pool, policy Policy) (*Postgres, error) {
	if !policy.Valid() {
		return nil, errors.New("invalid mastery policy")
	}
	raw, err := json.Marshal(policy)
	if err != nil {
		return nil, err
	}
	masteryPolicies := table.MasteryPolicies.FromSchema("")
	stmt := masteryPolicies.INSERT(masteryPolicies.Revision, masteryPolicies.Configuration).
		VALUES(policy.Revision, pg.StringExp(pg.CAST(db.Param(raw)).AS("jsonb"))).
		ON_CONFLICT().
		DO_NOTHING()
	if _, err := db.ExecStmt(ctx, pool, stmt); err != nil {
		return nil, fmt.Errorf("register mastery policy: %w", err)
	}
	var same bool
	masteryPolicies2 := table.MasteryPolicies.FromSchema("")
	stmt2 := pg.SELECT(masteryPolicies2.Configuration.EQ(pg.StringExp(pg.CAST(db.Param(raw)).AS("jsonb")))).
		FROM(masteryPolicies2).
		WHERE(masteryPolicies2.Revision.EQ(pg.StringExp(db.Param(policy.Revision))))
	if err := db.QueryRow(ctx, pool, stmt2).Scan(&same); err != nil {
		return nil, fmt.Errorf("verify mastery policy: %w", err)
	}
	if !same {
		return nil, ErrPolicyConflict
	}

	return &Postgres{
		pool:   pool,
		policy: policy,
	}, nil
}

func (p *Postgres) Get(ctx context.Context, actor, goal string) (Snapshot, error) {
	if !planner.ValidID(actor) || !planner.ValidID(goal) {
		return Snapshot{}, learnergoals.ErrInvalid
	}
	result := Snapshot{
		GoalID: goal,
		Policy: p.policy,
	}
	var raw []byte
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	masteryBaselines := table.MasteryBaselines.FromSchema("").AS("b")
	stmt := pg.SELECT(masteryBaselines.GoalVersion, masteryBaselines.ComputedAt, masteryBaselines.Topics, masteryBaselines.Truncated).
		FROM(
			learnerGoals.INNER_JOIN(
				masteryBaselines,
				pg.AND(masteryBaselines.GoalID.EQ(learnerGoals.ID), masteryBaselines.GoalVersion.EQ(learnerGoals.Version)),
			),
		).
		WHERE(
			pg.AND(
				learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))),
				learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))),
				masteryBaselines.PolicyRevision.EQ(pg.StringExp(db.Param(p.policy.Revision))),
			),
		)
	err := db.QueryRow(ctx, p.pool, stmt).
		Scan(&result.GoalVersion, &result.ComputedAt, &raw, &result.Truncated)
	if errors.Is(err, pgx.ErrNoRows) {
		return Snapshot{}, learnergoals.ErrNotFound
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("read mastery baseline: %w", err)
	}
	if err := json.Unmarshal(raw, &result.Topics); err != nil {
		return Snapshot{}, fmt.Errorf("decode mastery baseline: %w", err)
	}

	return result, nil
}

func (p *Postgres) Refresh(ctx context.Context, actor, goal string, version int64) (Snapshot, error) {
	if version < 1 || !planner.ValidID(actor) || !planner.ValidID(goal) {
		return Snapshot{}, learnergoals.ErrInvalid
	}
	snapshot := Snapshot{
		GoalID: goal,
		Policy: p.policy,
	}
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		var topics []string
		learnerGoals := table.LearnerGoals.FromSchema("")
		stmt := pg.SELECT(learnerGoals.Version, learnerGoals.TargetTopics, db.ClockTimestamp()).
			FROM(learnerGoals).
			WHERE(pg.AND(learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))), learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))))).
			FOR(pg.UPDATE())
		err := db.QueryRow(ctx, tx, stmt).Scan(&snapshot.GoalVersion, &topics, &snapshot.ComputedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return learnergoals.ErrNotFound
		}
		if err != nil {
			return err
		}
		if snapshot.GoalVersion != version {
			return learnergoals.ErrConflict
		}
		rows, truncated, err := loadEvidence(ctx, tx, actor, snapshot.ComputedAt)
		if err != nil {
			return err
		}
		result, used := summarize(p.policy, topics, rows, truncated)
		snapshot.Topics, snapshot.Truncated = result, truncated

		return saveSnapshot(ctx, tx, snapshot, used)
	})
	if err != nil {
		return Snapshot{}, fmt.Errorf("refresh mastery baseline: %w", err)
	}

	return snapshot, nil
}

func loadEvidence(ctx context.Context, tx pgx.Tx, actor string, until time.Time) ([]evidence, bool, error) {
	return loadEvidenceInto(ctx, tx, actor, until, nil)
}

func loadEvidenceInto(ctx context.Context, tx pgx.Tx, actor string, until time.Time, result []evidence) ([]evidence, bool, error) {
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
	recent := pg.CTE("recent").
		AS(
			pg.SELECT(
				learningTaskOutcomes.TaskID.AS("task_id"),
				learningTaskOutcomes.TaskVersionID.AS("task_version_id"),
				learningTaskOutcomes.SubmissionID.AS("submission_id"),
				learningTaskOutcomes.EventID.AS("event_id"),
				learningTaskOutcomes.CorrectionVersion.AS("correction_version"),
				learningTaskOutcomes.GradedAt.AS("graded_at"),
				learningTaskOutcomes.Verdict.AS("verdict"),
				learningTaskOutcomes.TopicIds.AS("topic_ids"),
				learningTaskOutcomes.TopicWeights.AS("topic_weights"),
			).
				FROM(learningTaskOutcomes).
				WHERE(
					pg.AND(
						learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(actor))),
						learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
						learningTaskOutcomes.GradedAt.LT_EQ(pg.TimestampzExp(db.Param(until))),
					),
				).
				ORDER_BY(learningTaskOutcomes.GradedAt.DESC(), learningTaskOutcomes.SubmissionID.ASC()).
				FETCH_FIRST(pg.IntExp(db.Param(maxEvidence + 1))).
				ROWS_ONLY(),
		)
	r := recent.ALIAS("r")
	learningTaskOutcomes2 := table.LearningTaskOutcomes.FromSchema("").AS("o")
	stmt := db.Materialized(
		pg.WITH(recent)(
			pg.SELECT(
				pg.CAST(pg.StringColumn("task_id").From(r)).AS_TEXT(),
				pg.CAST(pg.StringColumn("task_version_id").From(r)).AS_TEXT(),
				pg.CAST(pg.StringColumn("submission_id").From(r)).AS_TEXT(),
				pg.CAST(pg.StringColumn("event_id").From(r)).AS_TEXT(),
				pg.IntegerColumn("correction_version").From(r),
				pg.TimestampzColumn("graded_at").From(r),
				pg.StringColumn("verdict").From(r),
				pg.StringArrayColumn("topic_ids").From(r),
				pg.IntegerArrayColumn("topic_weights").From(r),
				pg.NOT(
					pg.EXISTS(
						pg.SELECT(pg.RawInt("1")).
							FROM(learningTaskOutcomes2).
							WHERE(
								pg.AND(
									learningTaskOutcomes2.LearnerID.EQ(pg.StringExp(db.Param(actor))),
									learningTaskOutcomes2.TaskID.EQ(pg.StringColumn("task_id").From(r)),
									learningTaskOutcomes2.EvidenceKind.EQ(pg.RawString("'independent'")),
									pg.ROW(learningTaskOutcomes2.GradedAt, learningTaskOutcomes2.SubmissionID).
										LT(pg.ROW(pg.TimestampzColumn("graded_at").From(r), pg.StringColumn("submission_id").From(r))),
								),
							),
					),
				),
			).
				FROM(r).
				ORDER_BY(pg.TimestampzColumn("graded_at").From(r).DESC(), pg.StringColumn("submission_id").From(r).ASC()),
		),
		"recent",
	)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	if result == nil {
		result = make([]evidence, 0, 16)
	}
	var count int
	for rows.Next() {
		count++
		if count > maxEvidence {
			break
		}
		var row evidence
		var first bool
		if err := rows.Scan(&row.TaskID, &row.TaskVersionID, &row.SubmissionID, &row.EventID, &row.CorrectionVersion,
			&row.GradedAt, &row.Verdict, &row.Topics, &row.Weights, &first); err != nil {
			return nil, false, err
		}
		if first {
			result = append(result, row)
		}
	}

	return result, count > maxEvidence, rows.Err()
}

func saveSnapshot(ctx context.Context, tx pgx.Tx, snapshot Snapshot, used []evidence) error {
	args, err := snapshotArgs(snapshot, used)
	if err != nil {
		return err
	}
	masteryBaselines := table.MasteryBaselines.FromSchema("")
	stmt := masteryBaselines.INSERT(
		masteryBaselines.GoalID,
		masteryBaselines.GoalVersion,
		masteryBaselines.PolicyRevision,
		masteryBaselines.ComputedAt,
		masteryBaselines.Topics,
		masteryBaselines.Evidence,
		masteryBaselines.Truncated,
	).
		VALUES(
			args[0],
			args[1],
			args[2],
			args[3],
			pg.StringExp(pg.CAST(db.Param(args[4])).AS("jsonb")),
			pg.StringExp(pg.CAST(db.Param(args[5])).AS("jsonb")),
			args[6],
		).
		ON_CONFLICT(masteryBaselines.GoalID).
		DO_UPDATE(
			pg.SET(
				masteryBaselines.GoalVersion.SET(masteryBaselines.EXCLUDED.GoalVersion),
				masteryBaselines.PolicyRevision.SET(masteryBaselines.EXCLUDED.PolicyRevision),
				masteryBaselines.ComputedAt.SET(masteryBaselines.EXCLUDED.ComputedAt),
				masteryBaselines.Topics.SET(masteryBaselines.EXCLUDED.Topics),
				masteryBaselines.Evidence.SET(masteryBaselines.EXCLUDED.Evidence),
				masteryBaselines.Truncated.SET(masteryBaselines.EXCLUDED.Truncated),
				masteryBaselines.EvidenceRefs.SET(pg.ArrayExp[pg.StringExpression](pg.Raw("NULL"))),
			),
		)
	_, err = db.ExecStmt(ctx, tx, stmt)

	return err
}

func snapshotArgs(snapshot Snapshot, used []evidence) ([]any, error) {
	topics, err := json.Marshal(snapshot.Topics)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(used)
	if err != nil {
		return nil, err
	}

	return []any{snapshot.GoalID, snapshot.GoalVersion, snapshot.Policy.Revision, snapshot.ComputedAt, topics, raw, snapshot.Truncated}, nil
}
