package learnergoals

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	completionqueue "github.com/overmindv/recommendations/internal/completion/queue"
	"github.com/overmindv/recommendations/internal/planner"
)

type command struct {
	Operation string `json:"operation"`
	GoalID    string `json:"goal_id,omitempty"`
	Version   int64  `json:"version,omitempty"`
	Body      any    `json:"body,omitempty"`
}

func LockBudget(ctx context.Context, tx pgx.Tx, actor string) error {
	stmt := pg.SELECT(pg.Func("pg_advisory_xact_lock", pg.Func("hashtextextended", db.Param(actor), pg.RawInt("198"))))
	_, err := db.ExecStmt(ctx, tx, stmt)

	return err
}

func TryLockBudget(ctx context.Context, tx pgx.Tx, actor string) (bool, error) {
	var locked bool
	stmt := pg.SELECT(pg.BoolExp(pg.Func("pg_try_advisory_xact_lock", pg.Func("hashtextextended", db.Param(actor), pg.RawInt("198")))))
	err := db.QueryRow(ctx, tx, stmt).Scan(&locked)

	return locked, err
}

func executeWrite[T any](ctx context.Context, store *Postgres, actor, requestID string, cmd command,
	validate func(context.Context) error, write func(pgx.Tx, time.Time) (T, error)) (T, error) {
	var result, zero T
	if !planner.ValidID(actor) || !planner.ValidID(requestID) {
		return zero, ErrInvalid
	}
	payload, err := json.Marshal(cmd)
	if err != nil {
		return zero, fmt.Errorf("encode learner goal request: %w", err)
	}
	digest := sha256.Sum256(payload)
	if validate != nil {
		// Проверка каталога не должна держать транзакцию или мешать возврату сохраненного ответа.
		replay := func() (bool, error) {
			return readReplay(ctx, store.pool, actor, requestID, store.now().UTC(), digest[:], &result)
		}
		if found, replayErr := replay(); found || replayErr != nil {
			return result, replayErr
		}
		if validateErr := validate(ctx); validateErr != nil {
			if found, replayErr := replay(); found || replayErr != nil {
				return result, replayErr
			}

			return zero, validateErr
		}
	}
	err = pgx.BeginTxFunc(ctx, store.pool, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	}, func(tx pgx.Tx) error {
		// После ожидания блокировки запросы должны увидеть записи предыдущей транзакции.
		if lockErr := LockBudget(ctx, tx, actor); lockErr != nil {
			return lockErr
		}
		now := store.now().UTC()
		if found, replayErr := readReplay(ctx, tx, actor, requestID, now, digest[:], &result); found || replayErr != nil {
			return replayErr
		}
		var count int
		learnerGoalRequests := table.LearnerGoalRequests.FromSchema("")
		stmt := pg.SELECT(pg.COUNT(pg.STAR)).
			FROM(learnerGoalRequests).
			WHERE(
				pg.AND(
					learnerGoalRequests.UserID.EQ(pg.StringExp(db.Param(actor))),
					learnerGoalRequests.ExpiresAt.GT(pg.TimestampzExp(db.Param(now))),
				),
			)
		if countErr := db.QueryRow(ctx, tx, stmt).
			Scan(&count); countErr != nil {
			return countErr
		}
		if count >= maxRequests {
			return ErrRequestLimit
		}
		value, writeErr := write(tx, now)
		if writeErr != nil {
			return writeErr
		}
		if store.completionChecks && (cmd.Operation == updateOperation || cmd.Operation == deleteOperation) {
			if scheduleErr := completionqueue.Request(ctx, tx, []string{actor}); scheduleErr != nil {
				return scheduleErr
			}
		}
		result = value
		response, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			return marshalErr
		}
		learnerGoalRequests2 := table.LearnerGoalRequests.FromSchema("")
		stmt2 := learnerGoalRequests2.INSERT(
			learnerGoalRequests2.UserID,
			learnerGoalRequests2.RequestID,
			learnerGoalRequests2.Fingerprint,
			learnerGoalRequests2.Response,
			learnerGoalRequests2.ExpiresAt,
		).
			VALUES(actor, requestID, digest[:], response, now.Add(idempotencyTTL)).
			ON_CONFLICT(learnerGoalRequests2.UserID, learnerGoalRequests2.RequestID).
			DO_UPDATE(
				pg.SET(
					learnerGoalRequests2.Fingerprint.SET(learnerGoalRequests2.EXCLUDED.Fingerprint),
					learnerGoalRequests2.Response.SET(learnerGoalRequests2.EXCLUDED.Response),
					learnerGoalRequests2.ExpiresAt.SET(learnerGoalRequests2.EXCLUDED.ExpiresAt),
				),
			)
		_, err = db.ExecStmt(ctx, tx, stmt2)

		return err
	})
	if err != nil {
		return zero, fmt.Errorf("write learner goal: %w", err)
	}

	return result, nil
}

func readReplay(ctx context.Context, q queryer, actor, requestID string, now time.Time, digest []byte, result any) (bool, error) {
	var savedHash, savedResponse []byte
	learnerGoalRequests := table.LearnerGoalRequests.FromSchema("")
	stmt := pg.SELECT(learnerGoalRequests.Fingerprint, learnerGoalRequests.Response).
		FROM(learnerGoalRequests).
		WHERE(
			pg.AND(
				learnerGoalRequests.UserID.EQ(pg.StringExp(db.Param(actor))),
				learnerGoalRequests.RequestID.EQ(pg.StringExp(db.Param(requestID))),
				learnerGoalRequests.ExpiresAt.GT(pg.TimestampzExp(db.Param(now))),
			),
		)
	err := db.QueryRow(ctx, q, stmt).Scan(&savedHash, &savedResponse)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	case !bytes.Equal(savedHash, digest):
		return true, ErrRequestUsed
	default:
		return true, json.Unmarshal(savedResponse, result)
	}
}

// PruneExpiredRequests очищает одну ограниченную партию истекших ключей.
func (p *Postgres) PruneExpiredRequests(ctx context.Context, limit int) (int64, error) {
	if limit < 1 || limit > 1000 {
		return 0, ErrInvalid
	}
	learnerGoalRequests := table.LearnerGoalRequests.FromSchema("")
	expired := pg.CTE("expired").
		AS(
			pg.SELECT(learnerGoalRequests.UserID.AS("user_id"), learnerGoalRequests.RequestID.AS("request_id")).
				FROM(learnerGoalRequests).
				WHERE(learnerGoalRequests.ExpiresAt.LT_EQ(pg.TimestampzExp(db.Param(p.now().UTC())))).
				ORDER_BY(learnerGoalRequests.ExpiresAt.ASC()).
				FETCH_FIRST(pg.IntExp(db.Param(limit))).
				ROWS_ONLY().
				FOR(pg.UPDATE().SKIP_LOCKED()),
		)
	learnerGoalRequests2 := table.LearnerGoalRequests.FromSchema("").AS("r")
	e := expired.ALIAS("e")
	stmt := pg.WITH(expired)(
		learnerGoalRequests2.DELETE().
			USING(e).
			WHERE(
				pg.AND(
					learnerGoalRequests2.UserID.EQ(pg.StringColumn("user_id").From(e)),
					learnerGoalRequests2.RequestID.EQ(pg.StringColumn("request_id").From(e)),
				),
			),
	)
	tag, err := db.ExecStmt(ctx, p.pool, stmt)

	return tag.RowsAffected(), err
}
