package completion

import (
	"context"
	"errors"
	"log/slog"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/learnergoals"
)

type Worker struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

func NewWorker(pool *pgxpool.Pool, log *slog.Logger) *Worker {
	return &Worker{
		pool: pool,
		log:  log,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		found, err := w.Step(ctx)
		if err == nil && found {
			continue
		}
		if err != nil && ctx.Err() == nil {
			w.log.Warn("goal completion check will retry")
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}

	return nil
}

func (w *Worker) Step(ctx context.Context) (bool, error) {
	work, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var learner, token string
	var now time.Time
	err := pgx.BeginFunc(work, w.pool, func(tx pgx.Tx) error {
		goalCompletionChecks := table.GoalCompletionChecks.FromSchema("")
		stmt := pg.SELECT(
			pg.CAST(goalCompletionChecks.LearnerID).AS_TEXT(),
			pg.CAST(goalCompletionChecks.Token).AS_TEXT(),
			db.StatementTimestamp(),
		).
			FROM(goalCompletionChecks).
			WHERE(goalCompletionChecks.ReadyAt.LT_EQ(db.StatementTimestamp())).
			ORDER_BY(goalCompletionChecks.ReadyAt.ASC(), goalCompletionChecks.LearnerID.ASC()).
			LIMIT(1).
			FOR(pg.UPDATE().SKIP_LOCKED())
		err := db.QueryRow(work, tx, stmt).Scan(&learner, &token, &now)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// Команды пользователя берут блокировку пользователя до записи в очередь.
		locked, err := learnergoals.TryLockBudget(work, tx, learner)
		if err != nil {
			return err
		}
		if !locked {
			goalCompletionChecks2 := table.GoalCompletionChecks.FromSchema("")
			stmt2 := goalCompletionChecks2.UPDATE(goalCompletionChecks2.ReadyAt).
				SET(pg.BinaryOperator(db.StatementTimestamp(), pg.INTERVAL(250, pg.MILLISECOND), "+")).
				WHERE(
					pg.AND(
						goalCompletionChecks2.LearnerID.EQ(pg.StringExp(db.Param(learner))),
						goalCompletionChecks2.Token.EQ(pg.StringExp(db.Param(token))),
					),
				)
			_, rescheduleErr := db.ExecStmt(work, tx, stmt2)

			return rescheduleErr
		}
		if reconcileErr := reconcile(work, tx, learner, now); reconcileErr != nil {
			return reconcileErr
		}
		goalCompletionChecks3 := table.GoalCompletionChecks.FromSchema("")
		stmt3 := goalCompletionChecks3.DELETE().
			WHERE(
				pg.AND(
					goalCompletionChecks3.LearnerID.EQ(pg.StringExp(db.Param(learner))),
					goalCompletionChecks3.Token.EQ(pg.StringExp(db.Param(token))),
				),
			)
		_, err = db.ExecStmt(work, tx, stmt3)

		return err
	})
	if err != nil && learner != "" {
		retry, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer done()
		goalCompletionChecks4 := table.GoalCompletionChecks.FromSchema("")
		stmt4 := goalCompletionChecks4.UPDATE(goalCompletionChecks4.ReadyAt).
			SET(pg.BinaryOperator(db.StatementTimestamp(), pg.INTERVAL(5, pg.SECOND), "+")).
			WHERE(
				pg.AND(
					goalCompletionChecks4.LearnerID.EQ(pg.StringExp(db.Param(learner))),
					goalCompletionChecks4.Token.EQ(pg.StringExp(db.Param(token))),
				),
			)
		_, retryErr := db.ExecStmt(retry, w.pool, stmt4)
		err = errors.Join(err, retryErr)
	}

	return learner != "", err
}
