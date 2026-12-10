package learnergoals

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
	"github.com/overmindv/recommendations/internal/planner"
)

type Postgres struct {
	pool             *pgxpool.Pool
	now              func() time.Time
	validate         GoalValidator
	completionChecks bool
}

type GoalValidator func(context.Context, Input) error

var _ Store = (*Postgres)(nil)

func NewPostgres(pool *pgxpool.Pool) *Postgres {
	return &Postgres{
		pool: pool,
		now:  time.Now,
	}
}

func NewValidatedPostgres(pool *pgxpool.Pool, validate GoalValidator) *Postgres {
	store := NewPostgres(pool)
	store.validate = validate

	return store
}

func (p Postgres) WithCompletionChecks() *Postgres {
	p.completionChecks = true

	return &p
}

func (p *Postgres) validateGoal(in Input) func(context.Context) error {
	if p.validate == nil {
		return nil
	}

	return func(ctx context.Context) error { return p.validate(ctx, in) }
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

type scanner interface{ Scan(...any) error }

func scanAvailability(row scanner) (Availability, error) {
	var result Availability
	err := row.Scan(&result.UserID, &result.WeeklyMinutes, &result.Timezone, &result.Version, &result.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}

	return result, err
}

func scanGoal(row scanner) (Goal, error) {
	var goal Goal
	var deadline *time.Time
	var raw []byte
	err := row.Scan(&goal.ID, &goal.UserID, &goal.Title, &goal.TemplateVersion, &goal.TargetTopics, &deadline,
		&goal.WeeklyMinutes, &goal.Active, &raw, &goal.Timezone, &goal.Version, &goal.CreatedAt, &goal.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Goal{}, ErrNotFound
	}
	if err != nil {
		return Goal{}, err
	}
	if deadline != nil {
		goal.Deadline = deadline.Format(dateLayout)
	}
	if err := json.Unmarshal(raw, &goal.Preferences); err != nil {
		return Goal{}, fmt.Errorf("decode learner goal preferences: %w", err)
	}

	return goal, nil
}

func (p *Postgres) GetAvailability(ctx context.Context, actor string) (Availability, error) {
	if !planner.ValidID(actor) {
		return Availability{}, ErrInvalid
	}

	return readAvailability(ctx, p.pool, actor)
}

func readAvailability(ctx context.Context, q queryer, actor string) (Availability, error) {
	learnerAvailability := table.LearnerAvailability.FromSchema("")
	stmt := pg.SELECT(
		pg.CAST(learnerAvailability.UserID).AS_TEXT(),
		learnerAvailability.WeeklyMinutes,
		learnerAvailability.Timezone,
		learnerAvailability.Version,
		learnerAvailability.UpdatedAt,
	).
		FROM(learnerAvailability).
		WHERE(learnerAvailability.UserID.EQ(pg.StringExp(db.Param(actor))))

	return scanAvailability(db.QueryRow(ctx, q, stmt))
}

func (p *Postgres) List(ctx context.Context, actor string) ([]Goal, error) {
	if !planner.ValidID(actor) {
		return nil, ErrInvalid
	}
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	learnerAvailability := table.LearnerAvailability.FromSchema("").AS("a")
	stmt := pg.SELECT(
		pg.CAST(learnerGoals.ID).AS_TEXT(),
		pg.CAST(learnerGoals.UserID).AS_TEXT(),
		learnerGoals.Title,
		learnerGoals.TemplateVersion,
		pg.CAST(learnerGoals.TargetTopics).AS_TEXT_ARRAY(),
		learnerGoals.Deadline,
		learnerGoals.WeeklyMinutes,
		learnerGoals.Active,
		learnerGoals.Preferences,
		learnerAvailability.Timezone,
		learnerGoals.Version,
		learnerGoals.CreatedAt,
		learnerGoals.UpdatedAt,
	).
		FROM(learnerGoals.INNER_JOIN(learnerAvailability, learnerAvailability.UserID.EQ(learnerGoals.UserID))).
		WHERE(learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor)))).
		ORDER_BY(learnerGoals.UpdatedAt.DESC(), learnerGoals.ID.ASC()).
		FETCH_FIRST(pg.IntExp(db.Param(MaxGoals))).
		ROWS_ONLY()
	rows, err := db.QueryRows(ctx, p.pool, stmt)
	if err != nil {
		return nil, fmt.Errorf("list learner goals: %w", err)
	}

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Goal, error) { return scanGoal(row) })
}

func (p *Postgres) Get(ctx context.Context, actor, id string) (Goal, error) {
	if !planner.ValidID(actor) || !planner.ValidID(id) {
		return Goal{}, ErrInvalid
	}

	return readGoal(ctx, p.pool, actor, id)
}

func readGoal(ctx context.Context, q queryer, actor, id string) (Goal, error) {
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	learnerAvailability := table.LearnerAvailability.FromSchema("").AS("a")
	stmt := pg.SELECT(
		pg.CAST(learnerGoals.ID).AS_TEXT(),
		pg.CAST(learnerGoals.UserID).AS_TEXT(),
		learnerGoals.Title,
		learnerGoals.TemplateVersion,
		pg.CAST(learnerGoals.TargetTopics).AS_TEXT_ARRAY(),
		learnerGoals.Deadline,
		learnerGoals.WeeklyMinutes,
		learnerGoals.Active,
		learnerGoals.Preferences,
		learnerAvailability.Timezone,
		learnerGoals.Version,
		learnerGoals.CreatedAt,
		learnerGoals.UpdatedAt,
	).
		FROM(learnerGoals.INNER_JOIN(learnerAvailability, learnerAvailability.UserID.EQ(learnerGoals.UserID))).
		WHERE(pg.AND(learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))), learnerGoals.ID.EQ(pg.StringExp(db.Param(id)))))

	return scanGoal(db.QueryRow(ctx, q, stmt))
}

func (p *Postgres) SaveAvailability(ctx context.Context, actor string, write Write, in AvailabilityInput) (Availability, error) {
	if in.validate() != nil || write.ExpectedVersion < 0 {
		return Availability{}, ErrInvalid
	}
	cmd := command{
		Operation: "availability",
		Version:   write.ExpectedVersion,
		Body:      in,
	}

	return executeWrite(ctx, p, actor, write.RequestID, cmd, nil, func(tx pgx.Tx, _ time.Time) (Availability, error) {
		existing, err := readAvailability(ctx, tx, actor)
		switch {
		case errors.Is(err, ErrNotFound) && write.ExpectedVersion == 0:
			learnerAvailability := table.LearnerAvailability.FromSchema("")
			stmt := learnerAvailability.INSERT(learnerAvailability.UserID, learnerAvailability.WeeklyMinutes, learnerAvailability.Timezone).
				VALUES(actor, in.WeeklyMinutes, in.Timezone).
				RETURNING(
					pg.CAST(learnerAvailability.UserID).AS_TEXT(),
					learnerAvailability.WeeklyMinutes,
					learnerAvailability.Timezone,
					learnerAvailability.Version,
					learnerAvailability.UpdatedAt,
				)

			return scanAvailability(db.QueryRow(ctx, tx, stmt))
		case err != nil:
			return Availability{}, err
		case existing.Version != write.ExpectedVersion:
			return Availability{}, ErrConflict
		}
		_, allocated, err := allocations(ctx, tx, actor)
		if err != nil {
			return Availability{}, err
		}
		if allocated > in.WeeklyMinutes {
			return Availability{}, ErrBudget
		}

		learnerAvailability2 := table.LearnerAvailability.FromSchema("")
		stmt2 := learnerAvailability2.UPDATE(
			learnerAvailability2.WeeklyMinutes,
			learnerAvailability2.Timezone,
			learnerAvailability2.Version,
			learnerAvailability2.UpdatedAt,
		).
			SET(db.Param(in.WeeklyMinutes), db.Param(in.Timezone), learnerAvailability2.Version.ADD(pg.RawInt("1")), db.StatementTimestamp()).
			WHERE(
				pg.AND(
					learnerAvailability2.UserID.EQ(pg.StringExp(db.Param(actor))),
					learnerAvailability2.Version.EQ(pg.IntExp(db.Param(write.ExpectedVersion))),
				),
			).
			RETURNING(
				pg.CAST(learnerAvailability2.UserID).AS_TEXT(),
				learnerAvailability2.WeeklyMinutes,
				learnerAvailability2.Timezone,
				learnerAvailability2.Version,
				learnerAvailability2.UpdatedAt,
			)

		return scanAvailability(db.QueryRow(ctx, tx, stmt2))
	})
}

func (p *Postgres) Create(ctx context.Context, actor, requestID string, in Input) (Goal, error) {
	normalized, err := normalize(in)
	if err != nil {
		return Goal{}, err
	}
	cmd := command{
		Operation: "create",
		Body:      normalized,
	}

	return executeWrite(ctx, p, actor, requestID, cmd, p.validateGoal(normalized), func(tx pgx.Tx, now time.Time) (Goal, error) {
		availability, err := readAvailability(ctx, tx, actor)
		if errors.Is(err, ErrNotFound) {
			return Goal{}, ErrNoAvailability
		}
		if err != nil {
			return Goal{}, err
		}
		if err = checkDeadline(normalized, availability, now); err != nil {
			return Goal{}, err
		}
		count, allocated, err := allocations(ctx, tx, actor)
		if err != nil {
			return Goal{}, err
		}
		if count >= MaxGoals {
			return Goal{}, ErrGoalLimit
		}
		if allocated+allocation(normalized) > availability.WeeklyMinutes {
			return Goal{}, ErrBudget
		}
		raw, err := json.Marshal(normalized.Preferences)
		if err != nil {
			return Goal{}, err
		}
		var id string
		learnerGoals := table.LearnerGoals.FromSchema("")
		stmt := learnerGoals.INSERT(
			learnerGoals.UserID,
			learnerGoals.Title,
			learnerGoals.TemplateVersion,
			learnerGoals.TargetTopics,
			learnerGoals.Deadline,
			learnerGoals.WeeklyMinutes,
			learnerGoals.Active,
			learnerGoals.Preferences,
		).
			VALUES(
				actor,
				normalized.Title,
				normalized.TemplateVersion,
				pg.ArrayExp[pg.StringExpression](pg.CAST(pg.CAST(db.Param(normalized.TargetTopics)).AS_TEXT_ARRAY()).AS("uuid[]")),
				pg.CAST(pg.NULLIF(pg.CAST(db.Param(normalized.Deadline)).AS_TEXT(), pg.RawString("''"))).AS_DATE(),
				normalized.WeeklyMinutes,
				normalized.Active,
				raw,
			).
			RETURNING(pg.CAST(learnerGoals.ID).AS_TEXT())
		err = db.QueryRow(ctx, tx, stmt).Scan(&id)
		if err != nil {
			return Goal{}, err
		}

		return readGoal(ctx, tx, actor, id)
	})
}

func (p *Postgres) Update(ctx context.Context, actor, id string, write Write, in Input) (Goal, error) {
	normalized, err := normalize(in)
	if err != nil || !planner.ValidID(id) || write.ExpectedVersion < 1 {
		return Goal{}, ErrInvalid
	}
	cmd := command{
		Operation: updateOperation,
		GoalID:    id,
		Version:   write.ExpectedVersion,
		Body:      normalized,
	}

	return executeWrite(ctx, p, actor, write.RequestID, cmd, p.validateGoal(normalized), func(tx pgx.Tx, now time.Time) (Goal, error) {
		old, err := readGoal(ctx, tx, actor, id)
		if err != nil {
			return Goal{}, err
		}
		if old.Version != write.ExpectedVersion {
			return Goal{}, ErrConflict
		}
		availability, err := readAvailability(ctx, tx, actor)
		if err != nil {
			return Goal{}, err
		}
		if err = checkDeadline(normalized, availability, now); err != nil {
			return Goal{}, err
		}
		_, allocated, err := allocations(ctx, tx, actor)
		if err != nil {
			return Goal{}, err
		}
		if allocated-allocation(old.Input)+allocation(normalized) > availability.WeeklyMinutes {
			return Goal{}, ErrBudget
		}
		raw, err := json.Marshal(normalized.Preferences)
		if err != nil {
			return Goal{}, err
		}
		learnerGoals := table.LearnerGoals.FromSchema("")
		stmt := learnerGoals.UPDATE(
			learnerGoals.Title,
			learnerGoals.TemplateVersion,
			learnerGoals.TargetTopics,
			learnerGoals.Deadline,
			learnerGoals.WeeklyMinutes,
			learnerGoals.Active,
			learnerGoals.Preferences,
			learnerGoals.Version,
			learnerGoals.UpdatedAt,
		).
			SET(
				db.Param(normalized.Title),
				db.Param(normalized.TemplateVersion),
				pg.ArrayExp[pg.StringExpression](pg.CAST(pg.CAST(db.Param(normalized.TargetTopics)).AS_TEXT_ARRAY()).AS("uuid[]")),
				pg.CAST(pg.NULLIF(pg.CAST(db.Param(normalized.Deadline)).AS_TEXT(), pg.RawString("''"))).AS_DATE(),
				db.Param(normalized.WeeklyMinutes),
				db.Param(normalized.Active),
				db.Param(raw),
				learnerGoals.Version.ADD(pg.RawInt("1")),
				db.StatementTimestamp(),
			).
			WHERE(
				pg.AND(
					learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))),
					learnerGoals.ID.EQ(pg.StringExp(db.Param(id))),
					learnerGoals.Version.EQ(pg.IntExp(db.Param(write.ExpectedVersion))),
				),
			)
		tag, err := db.ExecStmt(ctx, tx, stmt)
		if err != nil {
			return Goal{}, err
		}
		if tag.RowsAffected() != 1 {
			return Goal{}, ErrConflict
		}

		return readGoal(ctx, tx, actor, id)
	})
}

func (p *Postgres) Delete(ctx context.Context, actor, id string, write Write) error {
	if !planner.ValidID(id) || write.ExpectedVersion < 1 {
		return ErrInvalid
	}
	cmd := command{
		Operation: deleteOperation,
		GoalID:    id,
		Version:   write.ExpectedVersion,
	}
	_, err := executeWrite(ctx, p, actor, write.RequestID, cmd, nil, func(tx pgx.Tx, _ time.Time) (struct{}, error) {
		learnerGoals := table.LearnerGoals.FromSchema("")
		stmt := learnerGoals.DELETE().
			WHERE(
				pg.AND(
					learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))),
					learnerGoals.ID.EQ(pg.StringExp(db.Param(id))),
					learnerGoals.Version.EQ(pg.IntExp(db.Param(write.ExpectedVersion))),
				),
			)
		tag, err := db.ExecStmt(ctx, tx, stmt)
		if err == nil && tag.RowsAffected() == 0 {
			_, err = readGoal(ctx, tx, actor, id)
			if err == nil {
				err = ErrConflict
			}
		}

		return struct{}{}, err
	})

	return err
}

func allocations(ctx context.Context, tx pgx.Tx, actor string) (count, allocated int, err error) {
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := pg.SELECT(
		pg.COUNT(pg.STAR),
		pg.COALESCE(
			pg.CustomExpression(pg.SUM(learnerGoals.WeeklyMinutes), pg.Token("FILTER (WHERE"), learnerGoals.Active, pg.Token(")")),
			pg.RawInt("0"),
		),
	).
		FROM(learnerGoals).
		WHERE(learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))))
	err = db.QueryRow(ctx, tx, stmt).Scan(&count, &allocated)

	return count, allocated, err
}

func allocation(in Input) int {
	if in.Active {
		return in.WeeklyMinutes
	}

	return 0
}
