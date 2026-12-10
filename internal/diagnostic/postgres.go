package diagnostic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
)

type Postgres struct {
	pool *pgxpool.Pool
}

func NewPostgres(pool *pgxpool.Pool) *Postgres {
	return &Postgres{
		pool: pool,
	}
}

func readSession(row pgx.Row) (Session, error) {
	var s Session
	var raw, report []byte
	err := row.Scan(&s.ID, &s.GoalID, &s.GoalVersion, &s.Status, &s.StopRule.PolicyVersion,
		&s.StopRule.MaxTasks, &s.StopRule.BudgetMinutes, &s.EstimatedMinutes, &raw,
		&s.StartedAt, &s.ExpiresAt, &s.SkippedAt, &s.FinalizedAt, &report)
	if errors.Is(err, pgx.ErrNoRows) {
		return Session{}, ErrNotStarted
	}
	if err != nil {
		return Session{}, fmt.Errorf("read diagnostic session: %w", err)
	}
	if err := json.Unmarshal(raw, &s.Tasks); err != nil {
		return Session{}, fmt.Errorf("read diagnostic tasks: %w", err)
	}
	if report != nil {
		s.Report = new(Report)
		if reportErr := json.Unmarshal(report, s.Report); reportErr != nil {
			return Session{}, fmt.Errorf("read diagnostic report: %w", reportErr)
		}
	}
	s.Baseline = BaselineUnknown

	return s, nil
}

func sessionStatement(goal learnergoals.Goal, lock bool) pg.SelectStatement {
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	diagnosticSessions := table.DiagnosticSessions.FromSchema("").AS("s")
	stmt := pg.SELECT(
		pg.CAST(diagnosticSessions.ID).AS_TEXT(),
		pg.CAST(diagnosticSessions.GoalID).AS_TEXT(),
		diagnosticSessions.GoalVersion,
		pg.CASE().
			WHEN(
				pg.AND(
					diagnosticSessions.Status.EQ(pg.RawString("'ready'")),
					diagnosticSessions.ExpiresAt.LT_EQ(db.StatementTimestamp()),
				),
			).
			THEN(pg.RawString("'expired'")).
			ELSE(diagnosticSessions.Status),
		diagnosticSessions.PolicyVersion,
		diagnosticSessions.MaxTasks,
		diagnosticSessions.BudgetMinutes,
		diagnosticSessions.EstimatedMinutes,
		diagnosticSessions.Tasks,
		diagnosticSessions.StartedAt,
		diagnosticSessions.ExpiresAt,
		diagnosticSessions.SkippedAt,
		diagnosticSessions.FinalizedAt,
		diagnosticSessions.Report,
	).
		FROM(
			learnerGoals.INNER_JOIN(
				diagnosticSessions,
				pg.AND(diagnosticSessions.GoalID.EQ(learnerGoals.ID), diagnosticSessions.GoalVersion.EQ(learnerGoals.Version)),
			),
		).
		WHERE(
			pg.AND(
				learnerGoals.UserID.EQ(pg.StringExp(db.Param(goal.UserID))),
				learnerGoals.ID.EQ(pg.StringExp(db.Param(goal.ID))),
				learnerGoals.Version.EQ(pg.IntExp(db.Param(goal.Version))),
			),
		)
	if lock {
		stmt.FOR(pg.UPDATE().OF(diagnosticSessions))
	}

	return stmt
}

func (p *Postgres) get(ctx context.Context, goal learnergoals.Goal) (Session, error) {
	return readSession(db.QueryRow(ctx, p.pool, sessionStatement(goal, false)))
}

func (p *Postgres) save(ctx context.Context, goal learnergoals.Goal, selection Selection, skip bool) (Session, error) {
	if !selection.valid(skip) {
		return Session{}, ErrInvalidSelection
	}
	tasks, err := json.Marshal(selection.Tasks)
	if err != nil {
		return Session{}, fmt.Errorf("encode diagnostic tasks: %w", err)
	}
	var session Session
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		// Версия цели не должна измениться между подбором и записью сессии.
		if lockErr := lockGoalVersion(ctx, tx, goal); lockErr != nil {
			return lockErr
		}
		status := Ready
		if skip {
			status = Skipped
		} else if len(selection.Tasks) == 0 {
			status = NoTasks
		}
		diagnosticSessions := table.DiagnosticSessions.FromSchema("")
		stmt := diagnosticSessions.INSERT(
			diagnosticSessions.GoalID,
			diagnosticSessions.GoalVersion,
			diagnosticSessions.Status,
			diagnosticSessions.PolicyVersion,
			diagnosticSessions.MaxTasks,
			diagnosticSessions.BudgetMinutes,
			diagnosticSessions.EstimatedMinutes,
			diagnosticSessions.Tasks,
			diagnosticSessions.StartedAt,
			diagnosticSessions.ExpiresAt,
			diagnosticSessions.SkippedAt,
		).
			VALUES(
				goal.ID,
				goal.Version,
				status,
				selection.StopRule.PolicyVersion,
				selection.StopRule.MaxTasks,
				selection.StopRule.BudgetMinutes,
				selection.EstimatedMinutes,
				tasks,
				db.StatementTimestamp(),
				pg.BinaryOperator(
					db.StatementTimestamp(),
					pg.BinaryOperator(pg.CAST(db.Param(selection.StopRule.BudgetMinutes)).AS_SMALLINT(), pg.INTERVAL(1, pg.MINUTE), "*"),
					"+",
				),
				pg.CASE().WHEN(pg.StringExp(db.Param(status)).EQ(pg.RawString("'skipped'"))).THEN(db.StatementTimestamp()),
			).
			ON_CONFLICT(diagnosticSessions.GoalID).
			DO_UPDATE(
				pg.SET(
					diagnosticSessions.ID.SET(diagnosticSessions.EXCLUDED.ID),
					diagnosticSessions.GoalVersion.SET(diagnosticSessions.EXCLUDED.GoalVersion),
					diagnosticSessions.Status.SET(diagnosticSessions.EXCLUDED.Status),
					diagnosticSessions.PolicyVersion.SET(diagnosticSessions.EXCLUDED.PolicyVersion),
					diagnosticSessions.MaxTasks.SET(diagnosticSessions.EXCLUDED.MaxTasks),
					diagnosticSessions.BudgetMinutes.SET(diagnosticSessions.EXCLUDED.BudgetMinutes),
					diagnosticSessions.EstimatedMinutes.SET(diagnosticSessions.EXCLUDED.EstimatedMinutes),
					diagnosticSessions.Tasks.SET(diagnosticSessions.EXCLUDED.Tasks),
					diagnosticSessions.StartedAt.SET(diagnosticSessions.EXCLUDED.StartedAt),
					diagnosticSessions.ExpiresAt.SET(diagnosticSessions.EXCLUDED.ExpiresAt),
					diagnosticSessions.SkippedAt.SET(diagnosticSessions.EXCLUDED.SkippedAt),
					diagnosticSessions.FinalizedAt.SET(pg.RawTimestampz("NULL")),
					diagnosticSessions.Report.SET(pg.RawString("NULL")),
				).
					WHERE(diagnosticSessions.GoalVersion.LT(diagnosticSessions.EXCLUDED.GoalVersion)),
			)
		if _, saveErr := db.ExecStmt(ctx, tx, stmt); saveErr != nil {
			return saveErr
		}
		if skip {
			diagnosticSessions2 := table.DiagnosticSessions.FromSchema("")
			stmt2 := diagnosticSessions2.UPDATE(diagnosticSessions2.Status, diagnosticSessions2.SkippedAt).
				SET(pg.RawString("'skipped'"), db.StatementTimestamp()).
				WHERE(
					pg.AND(
						diagnosticSessions2.GoalID.EQ(pg.StringExp(db.Param(goal.ID))),
						diagnosticSessions2.GoalVersion.EQ(pg.IntExp(db.Param(goal.Version))),
						diagnosticSessions2.Status.NOT_IN(pg.RawString("'skipped'"), pg.RawString("'finalized'")),
					),
				)
			if _, skipErr := db.ExecStmt(ctx, tx, stmt2); skipErr != nil {
				return skipErr
			}
		}
		var readErr error
		session, readErr = readSession(db.QueryRow(ctx, tx, sessionStatement(goal, false)))

		return readErr
	})
	if err != nil {
		return Session{}, fmt.Errorf("save diagnostic session: %w", err)
	}

	return session, nil
}

func lockGoalVersion(ctx context.Context, tx pgx.Tx, goal learnergoals.Goal) error {
	var version int64
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := pg.SELECT(learnerGoals.Version).
		FROM(learnerGoals).
		WHERE(pg.AND(learnerGoals.ID.EQ(pg.StringExp(db.Param(goal.ID))), learnerGoals.UserID.EQ(pg.StringExp(db.Param(goal.UserID))))).
		FOR(pg.SHARE())
	err := db.QueryRow(ctx, tx, stmt).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return learnergoals.ErrNotFound
	}
	if err != nil {
		return err
	}
	if version != goal.Version {
		return learnergoals.ErrConflict
	}

	return nil
}
