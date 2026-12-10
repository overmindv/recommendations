package completion

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/mastery"
	"github.com/overmindv/recommendations/pkg/api/goalcompletion"
)

type savedState struct {
	State
	basis
	goal string
}

type transition struct {
	from  int64
	event goalcompletion.Event
}

func reconcile(ctx context.Context, tx pgx.Tx, learner string, now time.Time) error {
	states, err := loadStates(ctx, tx, learner)
	if err != nil {
		return err
	}
	plans, err := loadPlans(ctx, tx, learner, now)
	if err != nil {
		return err
	}
	type eligiblePlan struct {
		current bool
		basis
	}
	eligible := make(map[string][]eligiblePlan)
	var evidence *mastery.VerificationEvidence
	for _, plan := range plans {
		required := plan.requiredScores()
		if len(required) == 0 {
			continue
		}
		if evidence == nil {
			read, err := mastery.ReadVerificationEvidence(ctx, tx, learner, now)
			if err != nil {
				return err
			}
			evidence = &read
		}
		if plan.verified(*evidence, required) {
			eligible[plan.goal] = append(eligible[plan.goal], eligiblePlan{
				current: plan.current,
				basis:   plan.basis,
			})
		}
	}
	var changes []transition
	for _, state := range states {
		if !state.Verified || slices.ContainsFunc(eligible[state.goal], func(p eligiblePlan) bool {
			return state.planVersion == p.planVersion && slices.Equal(state.topics, p.topics)
		}) {
			continue
		}
		change, err := makeTransition(state, learner, false, now)
		if err != nil {
			return err
		}
		changes = append(changes, change)
		states[state.goal] = savedState{
			State: State{
				Version: change.event.AggregateVersion,
			},
			goal: state.goal,
		}
	}
	for _, plan := range plans {
		if !plan.current || states[plan.goal].Verified || !slices.ContainsFunc(eligible[plan.goal], func(p eligiblePlan) bool { return p.current }) {
			continue
		}
		state := savedState{
			State: states[plan.goal].State,
			goal:  plan.goal,
			basis: plan.basis,
		}
		change, err := makeTransition(state, learner, true, now)
		if err != nil {
			return err
		}
		changes = append(changes, change)
	}

	return storeTransitions(ctx, tx, changes)
}

func loadStates(ctx context.Context, tx pgx.Tx, learner string) (map[string]savedState, error) {
	goalCompletionState := table.GoalCompletionState.FromSchema("")
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	goalCompletionState2 := table.GoalCompletionState.FromSchema("").AS("s")
	combined := pg.UNION_ALL(
		pg.SELECT(
			pg.CAST(goalCompletionState.GoalID).AS_TEXT().AS("goal_id"),
			goalCompletionState.CompletionVersion.AS("completion_version"),
			goalCompletionState.Verified.AS("verified"),
			goalCompletionState.GoalVersion.AS("goal_version"),
			goalCompletionState.PlanVersion.AS("plan_version"),
			goalCompletionState.Topics.AS("topics"),
		).
			FROM(goalCompletionState).
			WHERE(goalCompletionState.LearnerID.EQ(pg.StringExp(db.Param(learner))).AND(goalCompletionState.Verified)),
		pg.SELECT(
			pg.CAST(goalCompletionState2.GoalID).AS_TEXT().AS("goal_id"),
			goalCompletionState2.CompletionVersion.AS("completion_version"),
			goalCompletionState2.Verified.AS("verified"),
			goalCompletionState2.GoalVersion.AS("goal_version"),
			goalCompletionState2.PlanVersion.AS("plan_version"),
			goalCompletionState2.Topics.AS("topics"),
		).
			FROM(learnerGoals.INNER_JOIN(goalCompletionState2, goalCompletionState2.GoalID.EQ(learnerGoals.ID))).
			WHERE(
				pg.AND(
					learnerGoals.UserID.EQ(pg.StringExp(db.Param(learner))),
					learnerGoals.Active,
					goalCompletionState2.LearnerID.EQ(pg.StringExp(db.Param(learner))),
					pg.NOT(goalCompletionState2.Verified),
				),
			),
	).AsTable("combined")
	stmt := pg.SELECT(
		pg.StringColumn("goal_id").From(combined).AS("goal_id"),
		pg.IntegerColumn("completion_version").From(combined).AS("completion_version"),
		pg.BoolColumn("verified").From(combined).AS("verified"),
		pg.IntegerColumn("goal_version").From(combined).AS("goal_version"),
		pg.IntegerColumn("plan_version").From(combined).AS("plan_version"),
		pg.StringArrayColumn("topics").From(combined).AS("topics"),
	).
		FROM(combined).
		LIMIT(65)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make(map[string]savedState)
	for rows.Next() {
		var state savedState
		if err := rows.Scan(&state.goal, &state.Version, &state.Verified, &state.goalVersion, &state.planVersion, &state.topics); err != nil {
			return nil, err
		}
		states[state.goal] = state
	}
	if len(states) > maxVerificationPlans {
		return nil, errors.New("too many goal completion states for a learner")
	}

	return states, rows.Err()
}

func makeTransition(state savedState, learner string, verified bool, now time.Time) (transition, error) {
	next, kind, err := state.Advance(verified)
	if err != nil || kind == "" {
		return transition{}, goalcompletion.ErrInvalid
	}
	id := pgtype.UUID{
		Valid: true,
	}
	if _, err := rand.Read(id.Bytes[:]); err != nil {
		return transition{}, err
	}
	id.Bytes[6] = id.Bytes[6]&0x0f | 0x40
	id.Bytes[8] = id.Bytes[8]&0x3f | 0x80
	event := goalcompletion.Event{
		EventID:          id.String(),
		Type:             kind,
		SchemaVersion:    goalcompletion.SchemaVersion,
		AggregateID:      state.goal,
		AggregateVersion: next.Version,
		OccurredAt:       now.UTC(),
		Payload: goalcompletion.Payload{
			LearnerID:         learner,
			BusinessAwardKey:  goalcompletion.BusinessAwardKey(state.goal),
			CompletionVersion: next.Version,
			GoalVersion:       state.goalVersion,
			PlanVersion:       state.planVersion,
			TargetTopicIDs:    state.topics,
		},
	}

	return transition{
		from:  state.Version,
		event: event,
	}, event.Validate()
}

func storeTransitions(ctx context.Context, tx pgx.Tx, changes []transition) error {
	if len(changes) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, change := range changes {
		event := change.event
		wire, err := json.Marshal(event)
		if err != nil {
			return err
		}
		p := event.Payload
		goalCompletionState := table.GoalCompletionState.FromSchema("").AS("s")
		saved := pg.CTE("saved").
			AS(
				goalCompletionState.INSERT(
					goalCompletionState.GoalID,
					goalCompletionState.LearnerID,
					goalCompletionState.CompletionVersion,
					goalCompletionState.Verified,
					goalCompletionState.GoalVersion,
					goalCompletionState.PlanVersion,
					goalCompletionState.Topics,
					goalCompletionState.ChangedAt,
				).
					VALUES(
						event.AggregateID,
						p.LearnerID,
						event.AggregateVersion,
						event.Type == goalcompletion.Completed,
						p.GoalVersion,
						p.PlanVersion,
						p.TargetTopicIDs,
						event.OccurredAt,
					).
					ON_CONFLICT(goalCompletionState.GoalID).
					DO_UPDATE(
						pg.SET(
							goalCompletionState.CompletionVersion.SET(goalCompletionState.EXCLUDED.CompletionVersion),
							goalCompletionState.Verified.SET(goalCompletionState.EXCLUDED.Verified),
							goalCompletionState.GoalVersion.SET(goalCompletionState.EXCLUDED.GoalVersion),
							goalCompletionState.PlanVersion.SET(goalCompletionState.EXCLUDED.PlanVersion),
							goalCompletionState.Topics.SET(goalCompletionState.EXCLUDED.Topics),
							goalCompletionState.ChangedAt.SET(goalCompletionState.EXCLUDED.ChangedAt),
						).
							WHERE(
								pg.AND(
									goalCompletionState.CompletionVersion.EQ(pg.IntExp(db.Param(change.from))),
									goalCompletionState.LearnerID.EQ(pg.StringExp(db.Param(p.LearnerID))),
								),
							),
					).
					RETURNING(goalCompletionState.GoalID.AS("goal_id")),
			)
		goalCompletionOutbox := table.GoalCompletionOutbox.FromSchema("")
		stmt := pg.WITH(saved)(
			goalCompletionOutbox.INSERT(
				goalCompletionOutbox.EventID,
				goalCompletionOutbox.GoalID,
				goalCompletionOutbox.CompletionVersion,
				goalCompletionOutbox.Payload,
			).
				QUERY(
					pg.SELECT(
						db.Param(event.EventID),
						pg.StringColumn("goal_id").From(saved),
						db.Param(event.AggregateVersion),
						db.Param(wire),
					).
						FROM(saved),
				),
		)
		db.Queue(batch, stmt)
	}
	results := tx.SendBatch(ctx, batch)
	defer func() { _ = results.Close() }()
	for range changes {
		tag, err := results.Exec()
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("goal completion changed before saving")
		}
	}

	return results.Close()
}
