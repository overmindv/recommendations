package goals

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
)

type Postgres struct {
	pool *pgxpool.Pool
}

func NewPostgres(pool *pgxpool.Pool) *Postgres {
	return &Postgres{
		pool: pool,
	}
}

func (p *Postgres) Get(ctx context.Context, userID string) (Goal, error) {
	var goal Goal
	var raw []byte
	practiceGoals := table.PracticeGoals.FromSchema("")
	stmt := pg.SELECT(
		practiceGoals.TopicIds,
		practiceGoals.Minutes,
		practiceGoals.SessionCount,
		practiceGoals.Revision,
		practiceGoals.UpdatedAt,
	).
		FROM(practiceGoals).
		WHERE(practiceGoals.UserID.EQ(pg.StringExp(db.Param(userID))))
	err := db.QueryRow(ctx, p.pool, stmt).
		Scan(&raw, &goal.Minutes, &goal.SessionCount, &goal.Revision, &goal.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Goal{}, ErrNotFound
	}
	if err != nil {
		return Goal{}, fmt.Errorf("read practice goal: %w", err)
	}
	if err := json.Unmarshal(raw, &goal.TopicIDs); err != nil {
		return Goal{}, fmt.Errorf("decode practice goal: %w", err)
	}

	return goal, nil
}

func (p *Postgres) Save(ctx context.Context, userID string, input Input) (Goal, error) {
	if err := Validate(input); err != nil {
		return Goal{}, err
	}
	raw, err := json.Marshal(input.TopicIDs)
	if err != nil {
		return Goal{}, fmt.Errorf("encode practice goal: %w", err)
	}
	var goal Goal
	practiceGoals := table.PracticeGoals.FromSchema("")
	stmt := practiceGoals.INSERT(practiceGoals.UserID, practiceGoals.TopicIds, practiceGoals.Minutes, practiceGoals.SessionCount).
		VALUES(userID, pg.StringExp(pg.CAST(db.Param(raw)).AS("jsonb")), input.Minutes, max(1, input.SessionCount)).
		ON_CONFLICT(practiceGoals.UserID).
		DO_UPDATE(
			pg.SET(
				practiceGoals.TopicIds.SET(practiceGoals.EXCLUDED.TopicIds),
				practiceGoals.Minutes.SET(practiceGoals.EXCLUDED.Minutes),
				practiceGoals.SessionCount.SET(practiceGoals.EXCLUDED.SessionCount),
				practiceGoals.Revision.SET(practiceGoals.Revision.ADD(pg.RawInt("1"))),
				practiceGoals.UpdatedAt.SET(pg.NOW()),
			),
		).
		RETURNING(
			practiceGoals.TopicIds,
			practiceGoals.Minutes,
			practiceGoals.SessionCount,
			practiceGoals.Revision,
			practiceGoals.UpdatedAt,
		)
	err = db.QueryRow(ctx, p.pool, stmt).
		Scan(&raw, &goal.Minutes, &goal.SessionCount, &goal.Revision, &goal.UpdatedAt)
	if err != nil {
		return Goal{}, fmt.Errorf("save practice goal: %w", err)
	}
	if err := json.Unmarshal(raw, &goal.TopicIDs); err != nil {
		return Goal{}, fmt.Errorf("decode saved practice goal: %w", err)
	}

	return goal, nil
}

func (p *Postgres) Delete(ctx context.Context, userID string) error {
	practiceGoals := table.PracticeGoals.FromSchema("")
	stmt := practiceGoals.DELETE().WHERE(practiceGoals.UserID.EQ(pg.StringExp(db.Param(userID))))
	if _, err := db.ExecStmt(ctx, p.pool, stmt); err != nil {
		return fmt.Errorf("delete practice goal: %w", err)
	}

	return nil
}
