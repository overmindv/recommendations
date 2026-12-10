package studyplans

import (
	"bytes"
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
	completionqueue "github.com/overmindv/recommendations/internal/completion/queue"
	"github.com/overmindv/recommendations/internal/learnergoals"
	"github.com/overmindv/recommendations/internal/planner"
)

type Postgres struct {
	pool               *pgxpool.Pool
	completionChecks   bool
	manualRebuildsOnly bool
}

func NewPostgres(pool *pgxpool.Pool) *Postgres {
	return &Postgres{
		pool: pool,
	}
}

func (p Postgres) WithCompletionChecks() *Postgres {
	p.completionChecks = true

	return &p
}

var readOnly = pgx.TxOptions{
	IsoLevel:   pgx.RepeatableRead,
	AccessMode: pgx.ReadOnly,
}

func (p *Postgres) Prepare(ctx context.Context, actor, goal string, input Generation) (Sources, *View, error) {
	if !input.valid(actor, goal) {
		return Sources{}, nil, ErrInvalid
	}
	var source Sources
	var replay *View
	err := pgx.BeginTxFunc(ctx, p.pool, readOnly, func(tx pgx.Tx) error {
		var err error
		source, err = readSources(ctx, tx, actor, goal)
		if err != nil {
			return err
		}
		replay, err = readReplay(ctx, tx, goal, input, source)
		if err != nil || replay != nil {
			return err
		}

		return checkExpected(source, input)
	})
	if err != nil {
		return Sources{}, nil, err
	}

	return source, replay, nil
}

func (p *Postgres) Save(ctx context.Context, actor, goal string, input Generation, source Sources, draft Draft) (View, error) {
	view, _, err := p.save(ctx, actor, goal, input, source, draft)

	return view, err
}

func (p *Postgres) save(ctx context.Context, actor, goal string, input Generation, source Sources, draft Draft) (View, bool, error) {
	if !input.valid(actor, goal) {
		return View{}, false, ErrInvalid
	}
	var saved View
	var replayed bool
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := learnergoals.LockBudget(ctx, tx, actor); err != nil {
			return err
		}
		current, err := readSources(ctx, tx, actor, goal)
		if err != nil {
			return err
		}
		replay, err := readReplay(ctx, tx, goal, input, current)
		if err != nil {
			return err
		}
		if replay != nil {
			saved, replayed = *replay, true

			return nil
		}
		if expectedErr := checkExpected(current, input); expectedErr != nil {
			return expectedErr
		}
		if current.Expected != source.Expected || current.Budget.ReservedMinutes != source.Budget.ReservedMinutes ||
			current.feedbackRevision != source.feedbackRevision {
			return ErrConflict
		}
		version := input.PlanVersion + 1
		if draftErr := saveDraft(ctx, tx, goal, version, current, draft, nil); draftErr != nil {
			return draftErr
		}
		digest := input.digest()
		studyPlanHeads := table.StudyPlanHeads.FromSchema("")
		stmt := studyPlanHeads.INSERT(studyPlanHeads.GoalID, studyPlanHeads.Version).
			VALUES(goal, version).
			ON_CONFLICT(studyPlanHeads.GoalID).
			DO_UPDATE(pg.SET(studyPlanHeads.Version.SET(studyPlanHeads.EXCLUDED.Version)))
		if _, headErr := db.ExecStmt(ctx, tx, stmt); headErr != nil {
			return headErr
		}
		studyPlanRequests := table.StudyPlanRequests.FromSchema("")
		stmt2 := studyPlanRequests.INSERT(
			studyPlanRequests.GoalID,
			studyPlanRequests.RequestID,
			studyPlanRequests.PayloadHash,
			studyPlanRequests.PlanVersion,
		).
			VALUES(goal, input.RequestID, digest[:], version)
		if _, requestErr := db.ExecStmt(ctx, tx, stmt2); requestErr != nil {
			return requestErr
		}
		current.PlanVersion = version
		if p.completionChecks {
			if scheduleErr := completionqueue.Request(ctx, tx, []string{actor}); scheduleErr != nil {
				return scheduleErr
			}
		}
		saved, err = readView(ctx, tx, goal, version, current)

		return err
	})
	if err != nil {
		return View{}, false, fmt.Errorf("save study plan: %w", err)
	}

	return saved, replayed, nil
}

func (p *Postgres) Current(ctx context.Context, actor, goal string) (View, error) {
	return p.current(ctx, actor, goal, 0)
}

func (p *Postgres) current(ctx context.Context, actor, goal string, maxAge time.Duration) (View, error) {
	if !planner.ValidID(actor) || !planner.ValidID(goal) {
		return View{}, ErrInvalid
	}
	var view View
	err := pgx.BeginTxFunc(ctx, p.pool, readOnly, func(tx pgx.Tx) error {
		var source Sources
		var value Freshness
		var err error
		if maxAge > 0 {
			source, value, err = readSourcesWithFreshness(ctx, tx, actor, goal, maxAge)
		} else {
			source, err = readSources(ctx, tx, actor, goal)
		}
		if err != nil {
			return err
		}
		if source.PlanVersion == 0 {
			return ErrNotFound
		}
		view, err = readView(ctx, tx, goal, source.PlanVersion, source)
		if err == nil && maxAge > 0 {
			view = restrictCatalog(view, value)
		}

		return err
	})
	if err != nil {
		return View{}, fmt.Errorf("read current study plan: %w", err)
	}

	return view, nil
}

func checkExpected(source Sources, input Generation) error {
	if !source.Active || source.Expected != input.Expected {
		return ErrConflict
	}
	if source.pausedAt != nil {
		return ErrStepBlocked
	}
	if source.PlanVersion >= MaxVersionsPerGoal {
		return ErrLimit
	}

	return nil
}

func sourcesStatement(actor, goal string) pg.SelectStatement {
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	learnerAvailability := table.LearnerAvailability.FromSchema("").AS("a")
	studyPlanHeads := table.StudyPlanHeads.FromSchema("").AS("h")
	studyPlanFeedbackState := table.StudyPlanFeedbackState.FromSchema("").AS("f")
	other := table.LearnerGoals.FromSchema("").AS("other")

	return pg.SELECT(
		learnerGoals.Version,
		learnerAvailability.Version,
		pg.COALESCE(studyPlanHeads.Version, pg.RawInt("0")),
		learnerGoals.TargetTopics,
		learnerGoals.Preferences,
		learnerGoals.Active,
		learnerAvailability.Timezone,
		pg.COALESCE(pg.TO_CHAR(learnerGoals.Deadline, pg.RawString("'YYYY-MM-DD'")), pg.RawString("''")),
		learnerAvailability.WeeklyMinutes,
		learnerGoals.WeeklyMinutes,
		pg.WRAP(
			pg.SELECT(pg.COALESCE(pg.SUM(other.WeeklyMinutes), pg.RawInt("0"))).
				FROM(other).
				WHERE(pg.AND(other.UserID.EQ(learnerGoals.UserID), other.Active, other.ID.NOT_EQ(learnerGoals.ID))),
		),
		pg.COALESCE(studyPlanFeedbackState.Revision, pg.RawInt("0")),
		studyPlanFeedbackState.PausedAt,
		pg.COALESCE(studyPlanFeedbackState.BudgetFromPlan, pg.RawInt("0")),
		pg.COALESCE(studyPlanFeedbackState.BudgetGoalVersion, pg.RawInt("0")),
		learnerGoals.TemplateVersion,
	).
		FROM(
			learnerGoals.INNER_JOIN(learnerAvailability, learnerAvailability.UserID.EQ(learnerGoals.UserID)).
				LEFT_JOIN(studyPlanHeads, studyPlanHeads.GoalID.EQ(learnerGoals.ID)).
				LEFT_JOIN(studyPlanFeedbackState, studyPlanFeedbackState.GoalID.EQ(learnerGoals.ID)),
		).
		WHERE(pg.AND(learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))), learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor)))))
}

func readSources(ctx context.Context, tx pgx.Tx, actor, goal string) (Sources, error) {
	return scanSources(db.QueryRow(ctx, tx, sourcesStatement(actor, goal)), actor)
}

func scanSources(row pgx.Row, actor string) (Sources, error) {
	s := Sources{
		actor: actor,
	}
	var preferences []byte
	err := row.Scan(&s.GoalVersion, &s.AvailabilityVersion, &s.PlanVersion, &s.TargetTopics, &preferences, &s.Active,
		&s.Budget.Timezone, &s.Budget.Deadline, &s.Budget.AvailableMinutes, &s.Budget.GoalMinutes, &s.Budget.ReservedMinutes,
		&s.feedbackRevision, &s.pausedAt, &s.budgetFromPlan, &s.budgetGoalVersion, &s.TemplateVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sources{}, ErrNotFound
	}
	if err != nil {
		return Sources{}, fmt.Errorf("read study plan sources: %w", err)
	}
	var settings learnergoals.Preferences
	if err := json.Unmarshal(preferences, &settings); err != nil {
		return Sources{}, fmt.Errorf("decode study preferences: %w", err)
	}
	s.AllowedLanguages = settings.Languages
	s.Budget.MaxWeeks = planner.MaxLearningWeeks

	return s, nil
}

func lockPlanGoal(ctx context.Context, tx pgx.Tx, actor, goal string) error {
	var found bool
	learnerGoals := table.LearnerGoals.FromSchema("")
	stmt := pg.SELECT(pg.RawBool("TRUE")).
		FROM(learnerGoals).
		WHERE(pg.AND(learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))), learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))))).
		FOR(pg.UPDATE())
	err := db.QueryRow(ctx, tx, stmt).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}

	return err
}

func readReplay(ctx context.Context, tx pgx.Tx, goal string, input Generation, source Sources) (*View, error) {
	var version int64
	var savedHash []byte
	studyPlanRequests := table.StudyPlanRequests.FromSchema("")
	stmt := pg.SELECT(studyPlanRequests.PlanVersion, studyPlanRequests.PayloadHash).
		FROM(studyPlanRequests).
		WHERE(
			pg.AND(
				studyPlanRequests.GoalID.EQ(pg.StringExp(db.Param(goal))),
				studyPlanRequests.RequestID.EQ(pg.StringExp(db.Param(input.RequestID))),
			),
		)
	err := db.QueryRow(ctx, tx, stmt).Scan(&version, &savedHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	digest := input.digest()
	if !bytes.Equal(savedHash, digest[:]) {
		return nil, ErrRequestUsed
	}
	view, err := readView(ctx, tx, goal, version, source)

	return &view, err
}
