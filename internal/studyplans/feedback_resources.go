package studyplans

import (
	"context"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
	"github.com/overmindv/recommendations/internal/ranking"
)

type resourceID struct {
	kind ranking.Kind
	id   string
}

func applyResourceFeedback(ctx context.Context, pool *pgxpool.Pool, goal string, topics []string, input *planner.LearningRequest, now time.Time) error {
	if len(input.Resources) == 0 {
		return nil
	}
	if len(input.Resources) > ranking.MaxCandidates {
		return ErrInvalid
	}

	return pgx.BeginTxFunc(ctx, pool, readOnly, func(tx pgx.Tx) error {
		hints, err := readDifficultyHints(ctx, tx, goal, topics, now)
		if err != nil {
			return err
		}
		excluded, err := readCooldowns(ctx, tx, goal, input.Resources, now)
		if err != nil {
			return err
		}
		input.DifficultyHints = hints
		if len(excluded) != 0 {
			input.Resources = slices.Clone(input.Resources)
			for i := range input.Resources {
				row := &input.Resources[i]
				if excluded[resourceID{row.Kind, row.ID}] {
					row.Available = false
				}
			}
		}

		return nil
	})
}

func readDifficultyHints(ctx context.Context, tx pgx.Tx, goal string, topics []string, now time.Time) (map[string]int, error) {
	studyPlanFeedback := table.StudyPlanFeedback.FromSchema("")
	recent := pg.CTE("recent").
		AS(
			pg.SELECT(
				studyPlanFeedback.PlanVersion.AS("plan_version"),
				studyPlanFeedback.Ordinal.AS("ordinal"),
				studyPlanFeedback.Action.AS("action"),
				studyPlanFeedback.AcceptedAt.AS("accepted_at"),
				studyPlanFeedback.RequestID.AS("request_id"),
			).
				FROM(studyPlanFeedback).
				WHERE(
					pg.AND(
						studyPlanFeedback.GoalID.EQ(pg.StringExp(db.Param(goal))),
						studyPlanFeedback.Action.IN(pg.RawString("'too_easy'"), pg.RawString("'too_hard'")),
						studyPlanFeedback.AcceptedAt.GT_EQ(
							pg.TimestampzExp(pg.BinaryOperator(pg.CAST(db.Param(now)).AS_TIMESTAMPZ(), pg.INTERVAL(7, pg.DAY), "-")),
						),
					),
				).
				ORDER_BY(studyPlanFeedback.AcceptedAt.DESC(), studyPlanFeedback.RequestID.ASC()).
				LIMIT(128),
		)
	f := recent.ALIAS("f")
	studyPlanItems := table.StudyPlanItems.FromSchema("").AS("i")
	stmt := db.Materialized(
		pg.WITH(recent)(
			pg.SELECT(
				pg.CAST(studyPlanItems.TopicID).AS_TEXT(),
				pg.CASE().
					WHEN(pg.StringColumn("action").From(f).EQ(pg.RawString("'too_easy'"))).
					THEN(pg.RawInt("1")).
					ELSE(pg.RawInt("-1")),
			).
				DISTINCT(studyPlanItems.TopicID).
				FROM(
					f.INNER_JOIN(
						studyPlanItems,
						pg.AND(
							studyPlanItems.GoalID.EQ(pg.StringExp(db.Param(goal))),
							studyPlanItems.PlanVersion.EQ(pg.IntegerColumn("plan_version").From(f)),
							studyPlanItems.Ordinal.EQ(pg.IntegerColumn("ordinal").From(f)),
						),
					),
				).
				WHERE(studyPlanItems.TopicID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]"))))).
				ORDER_BY(
					studyPlanItems.TopicID.ASC(),
					pg.TimestampzColumn("accepted_at").From(f).DESC(),
					pg.StringColumn("request_id").From(f).ASC(),
				),
		),
		"recent",
	)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	hints := make(map[string]int)
	for rows.Next() {
		var id string
		var shift int
		if err := rows.Scan(&id, &shift); err != nil {
			return nil, err
		}
		hints[id] = shift
	}

	return hints, rows.Err()
}

func readCooldowns(ctx context.Context, tx pgx.Tx, goal string, candidates []planner.StudyResource, now time.Time) (map[resourceID]bool, error) {
	kinds, ids := make([]string, 0, len(candidates)), make([]string, 0, len(candidates))
	seen := make(map[resourceID]bool, len(candidates))
	for _, row := range candidates {
		key := resourceID{row.Kind, row.ID}
		if !seen[key] {
			seen[key] = true
			kinds, ids = append(kinds, string(row.Kind)), append(ids, row.ID)
		}
	}
	candidate := pg.LATERAL(
		pg.SELECT(
			pg.Func("unnest", pg.CAST(db.Param(kinds)).AS_TEXT_ARRAY()).AS("kind"),
			pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(ids)).AS("uuid[]"))).AS("id"),
		),
	).
		AS("candidate")
	studyPlanResourceCooldowns := table.StudyPlanResourceCooldowns.FromSchema("").AS("c")
	stmt := pg.SELECT(studyPlanResourceCooldowns.Kind, pg.CAST(studyPlanResourceCooldowns.ResourceID).AS_TEXT()).
		FROM(
			candidate.INNER_JOIN(
				studyPlanResourceCooldowns,
				pg.AND(
					studyPlanResourceCooldowns.GoalID.EQ(pg.StringExp(db.Param(goal))),
					studyPlanResourceCooldowns.Kind.EQ(pg.StringColumn("kind").From(candidate)),
					studyPlanResourceCooldowns.ResourceID.EQ(pg.StringColumn("id").From(candidate)),
				),
			),
		).
		WHERE(studyPlanResourceCooldowns.ExpiresAt.GT(pg.TimestampzExp(db.Param(now))))
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	excluded := make(map[resourceID]bool)
	for rows.Next() {
		var key resourceID
		if err := rows.Scan(&key.kind, &key.id); err != nil {
			return nil, err
		}
		excluded[key] = true
	}

	return excluded, rows.Err()
}
