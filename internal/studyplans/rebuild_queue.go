package studyplans

import (
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	completionqueue "github.com/overmindv/recommendations/internal/completion/queue"
	"github.com/overmindv/recommendations/internal/learnergoals"
	"github.com/overmindv/recommendations/internal/planner"
)

var (
	ErrLeaseLost    = errors.New("study rebuild lease is no longer current")
	ErrStaleRebuild = errors.New("study rebuild requires a new manual plan version")
)

type RebuildJob struct {
	GoalID   string
	Actor    string
	Token    string
	Revision int64
}

func (job RebuildJob) valid() bool {
	return planner.ValidID(job.GoalID) && planner.ValidID(job.Actor) && planner.ValidID(job.Token) && job.Revision > 0
}

type RebuildBase struct {
	Source Sources
	Plan   View
}

// Фиксированный литерал сохраняет выражение индексов очереди в generic plan.
func rebuildReadyAt(queue *table.StudyPlanRebuildsTable) pg.TimestampzExpression {
	never := pg.RawTimestampz("'-infinity'::timestamptz")

	return pg.TimestampzExp(pg.GREATEST(queue.AvailableAt, pg.COALESCE(queue.RetryAt, never), pg.COALESCE(queue.LeasedUntil, never)))
}

func (p Postgres) WithManualRebuildsOnly() *Postgres {
	p.manualRebuildsOnly = true

	return &p
}

func (p *Postgres) ClaimRebuild(ctx context.Context, lifetime time.Duration) (RebuildJob, bool, error) {
	if lifetime < time.Second || lifetime > 5*time.Minute {
		return RebuildJob{}, false, ErrInvalid
	}
	var job RebuildJob
	studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("")
	readyAt := rebuildReadyAt(studyPlanRebuilds)
	filter := readyAt.LT_EQ(db.StatementTimestamp())
	if p.manualRebuildsOnly {
		filter = studyPlanRebuilds.Priority.AND(filter)
	}
	ready := pg.CTE("ready").AS(
		pg.SELECT(studyPlanRebuilds.GoalID.AS("goal_id")).
			FROM(studyPlanRebuilds).
			WHERE(filter).
			ORDER_BY(readyAt.ASC(), studyPlanRebuilds.GoalID.ASC()).
			LIMIT(1).
			FOR(pg.UPDATE().SKIP_LOCKED()),
	)
	studyPlanRebuilds2 := table.StudyPlanRebuilds.FromSchema("").AS("q")
	claimed := pg.CTE("claimed").
		AS(
			studyPlanRebuilds2.UPDATE(studyPlanRebuilds2.LeaseToken, studyPlanRebuilds2.LeasedUntil).
				SET(
					pg.StringExp(pg.Func("gen_random_uuid")),
					pg.BinaryOperator(
						db.StatementTimestamp(),
						pg.BinaryOperator(pg.CAST(db.Param(lifetime.Microseconds())).AS_BIGINT(), pg.INTERVAL(1, pg.MICROSECOND), "*"),
						"+",
					),
				).
				FROM(ready).
				WHERE(studyPlanRebuilds2.GoalID.EQ(pg.StringColumn("goal_id").From(ready))).
				RETURNING(
					studyPlanRebuilds2.GoalID.AS("goal_id"),
					studyPlanRebuilds2.LeaseToken.AS("lease_token"),
					studyPlanRebuilds2.Revision.AS("revision"),
				),
		)
	c := claimed.ALIAS("c")
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	stmt := pg.WITH(ready, claimed)(
		pg.SELECT(
			pg.CAST(pg.StringColumn("goal_id").From(c)).AS_TEXT(),
			pg.CAST(learnerGoals.UserID).AS_TEXT(),
			pg.CAST(pg.StringColumn("lease_token").From(c)).AS_TEXT(),
			pg.IntegerColumn("revision").From(c),
		).
			FROM(c.INNER_JOIN(learnerGoals, learnerGoals.ID.EQ(pg.StringColumn("goal_id").From(c)))),
	)
	err := db.QueryRow(ctx, p.pool, stmt).
		Scan(&job.GoalID, &job.Actor, &job.Token, &job.Revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return RebuildJob{}, false, nil
	}
	if err != nil {
		return RebuildJob{}, false, fmt.Errorf("claim study rebuild: %w", err)
	}

	return job, true, nil
}

func (p *Postgres) ReleaseRebuild(ctx context.Context, job RebuildJob, retry time.Duration) error {
	if !job.valid() || retry < 0 || retry > 5*time.Minute {
		return ErrInvalid
	}
	studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("")
	stmt := studyPlanRebuilds.UPDATE(studyPlanRebuilds.LeaseToken, studyPlanRebuilds.LeasedUntil, studyPlanRebuilds.RetryAt).
		SET(
			pg.NULL,
			pg.NULL,
			pg.CASE().
				WHEN(
					pg.AND(
						studyPlanRebuilds.Revision.EQ(pg.IntExp(db.Param(job.Revision))),
						pg.CAST(db.Param(retry.Microseconds())).AS_BIGINT().GT(pg.RawInt("0")),
					),
				).
				THEN(
					pg.BinaryOperator(
						db.StatementTimestamp(),
						pg.BinaryOperator(pg.CAST(db.Param(retry.Microseconds())).AS_BIGINT(), pg.INTERVAL(1, pg.MICROSECOND), "*"),
						"+",
					),
				).
				ELSE(studyPlanRebuilds.RetryAt),
		).
		WHERE(
			pg.AND(
				studyPlanRebuilds.GoalID.EQ(pg.StringExp(db.Param(job.GoalID))),
				studyPlanRebuilds.LeaseToken.EQ(pg.StringExp(db.Param(job.Token))),
			),
		)
	_, err := db.ExecStmt(ctx, p.pool, stmt)

	return err
}

func (p *Postgres) DiscardRebuild(ctx context.Context, job RebuildJob) error {
	if !job.valid() {
		return ErrInvalid
	}

	return acknowledgeRebuild(ctx, p.pool, job)
}

func (p *Postgres) LoadRebuild(ctx context.Context, job RebuildJob) (RebuildBase, error) {
	if !job.valid() {
		return RebuildBase{}, ErrInvalid
	}
	var base RebuildBase
	err := pgx.BeginTxFunc(ctx, p.pool, readOnly, func(tx pgx.Tx) error {
		if err := checkRebuildLease(ctx, tx, job, false); err != nil {
			return err
		}
		source, err := readSources(ctx, tx, job.Actor, job.GoalID)
		if err != nil {
			return err
		}
		if !source.Active || source.PlanVersion == 0 {
			return ErrNotFound
		}
		if source.PlanVersion >= MaxVersionsPerGoal {
			return ErrLimit
		}
		view, err := readView(ctx, tx, job.GoalID, source.PlanVersion, source)
		if err != nil {
			return err
		}
		if !canRebuild(source, view) {
			return ErrStaleRebuild
		}
		if err := observeNextCheck(ctx, tx, job.Actor, &view); err != nil {
			return err
		}
		base = RebuildBase{
			Source: source,
			Plan:   view,
		}

		return nil
	})
	if err != nil {
		return RebuildBase{}, err
	}

	return base, nil
}

func (p *Postgres) CommitRebuild(ctx context.Context, job RebuildJob, base RebuildBase, draft *Draft) error {
	if !job.valid() || base.Plan.GoalID != job.GoalID || base.Source.actor != job.Actor ||
		base.Plan.Version < 1 || base.Plan.Version != base.Source.PlanVersion {
		return ErrInvalid
	}
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := learnergoals.LockBudget(ctx, tx, job.Actor); err != nil {
			return err
		}
		// Прием оценок тоже блокирует цель до записи в очередь.
		if err := lockPlanGoal(ctx, tx, job.Actor, job.GoalID); err != nil {
			return err
		}
		if leaseErr := checkRebuildLease(ctx, tx, job, true); leaseErr != nil {
			return leaseErr
		}
		current, err := readSources(ctx, tx, job.Actor, job.GoalID)
		if err != nil {
			return err
		}
		if current.Expected != base.Source.Expected || current.Budget.ReservedMinutes != base.Source.Budget.ReservedMinutes ||
			current.feedbackRevision != base.Source.feedbackRevision || !current.Active {
			return ErrConflict
		}
		view, err := readView(ctx, tx, job.GoalID, current.PlanVersion, current)
		if err != nil {
			return err
		}
		if err := observeNextCheck(ctx, tx, job.Actor, &view); err != nil {
			return err
		}
		if !canRebuild(current, view) || !sameProtected(view, base.Plan) {
			return ErrConflict
		}
		if draft != nil {
			if err := saveRebuiltVersion(ctx, tx, current, view, *draft); err != nil {
				return err
			}
			if p.completionChecks {
				if err := completionqueue.Request(ctx, tx, []string{job.Actor}); err != nil {
					return err
				}
			}
		}

		return acknowledgeRebuild(ctx, tx, job)
	})
	if err != nil {
		return fmt.Errorf("commit study rebuild: %w", err)
	}

	return nil
}

func canRebuild(source Sources, view View) bool {
	return source.Active && source.pausedAt == nil && (!view.Stale || source.approvedBudgetChange(view))
}

func (s Sources) approvedBudgetChange(view View) bool {
	return s.budgetFromPlan == view.Version && s.budgetGoalVersion == s.GoalVersion &&
		s.AvailabilityVersion == view.AvailabilityVersion && s.GoalVersion > view.GoalVersion
}

type rebuildExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func acknowledgeRebuild(ctx context.Context, q rebuildExecutor, job RebuildJob) error {
	studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("")
	stmt := studyPlanRebuilds.DELETE().
		WHERE(
			pg.AND(
				studyPlanRebuilds.GoalID.EQ(pg.StringExp(db.Param(job.GoalID))),
				studyPlanRebuilds.LeaseToken.EQ(pg.StringExp(db.Param(job.Token))),
				studyPlanRebuilds.Revision.EQ(pg.IntExp(db.Param(job.Revision))),
				studyPlanRebuilds.LeasedUntil.GT(db.StatementTimestamp()),
			),
		)
	tag, err := db.ExecStmt(ctx, q, stmt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	return nil
}

func checkRebuildLease(ctx context.Context, tx pgx.Tx, job RebuildJob, lock bool) error {
	studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("")
	stmt := pg.SELECT(pg.RawBool("TRUE")).
		FROM(studyPlanRebuilds).
		WHERE(
			pg.AND(
				studyPlanRebuilds.GoalID.EQ(pg.StringExp(db.Param(job.GoalID))),
				studyPlanRebuilds.LeaseToken.EQ(pg.StringExp(db.Param(job.Token))),
				studyPlanRebuilds.Revision.EQ(pg.IntExp(db.Param(job.Revision))),
				studyPlanRebuilds.LeasedUntil.GT(db.StatementTimestamp()),
			),
		)
	if lock {
		stmt.FOR(pg.UPDATE())
	}
	var found bool
	err := db.QueryRow(ctx, tx, stmt).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}

	return err
}
