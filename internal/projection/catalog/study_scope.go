package catalog

import (
	"context"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
	"github.com/overmindv/recommendations/internal/ranking"
)

var ErrStudyScopeLimit = errors.New("study scope exceeds supported topic count")

func ReadStudyScope(ctx context.Context, tx pgx.Tx, targets []string) (map[string]ranking.Topic, []string, error) {
	if len(targets) < 1 || len(targets) > 16 {
		return nil, nil, ErrNotFound
	}
	for _, target := range targets {
		if !planner.ValidID(target) {
			return nil, nil, ErrNotFound
		}
	}
	var generation int64
	catalogProjectionState := table.CatalogProjectionState.FromSchema("")
	stmt := pg.SELECT(catalogProjectionState.ActiveGeneration).FROM(catalogProjectionState).WHERE(catalogProjectionState.Singleton)
	if err := db.QueryRow(ctx, tx, stmt).Scan(&generation); err != nil {
		return nil, nil, fmt.Errorf("read active catalog generation: %w", err)
	}
	if generation == 0 {
		return nil, nil, ErrNotReady
	}
	reachable := pg.CTE("reachable", pg.StringColumn("id"))
	wanted := pg.LATERAL(
		pg.SELECT(pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(targets)).AS("uuid[]"))).AS("target")),
	).
		AS("wanted")
	r := reachable.ALIAS("r")
	catalogProjectedPrerequisites := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
	pre := pg.LATERAL(
		pg.SELECT(catalogProjectedPrerequisites.PrerequisiteID.AS("prerequisite_id")).
			FROM(catalogProjectedPrerequisites).
			WHERE(
				pg.AND(
					catalogProjectedPrerequisites.Generation.EQ(pg.IntExp(db.Param(generation))),
					catalogProjectedPrerequisites.TopicID.EQ(pg.StringColumn("id").From(r)),
					pg.NOT(catalogProjectedPrerequisites.Tombstone),
				),
			).
			ORDER_BY(catalogProjectedPrerequisites.PrerequisiteID.ASC()).
			FETCH_FIRST(pg.IntExp(db.Param(ranking.MaxTopics + 1))).
			ROWS_ONLY(),
	).
		AS("pre")
	reachable.AS(
		pg.UNION(
			pg.SELECT(pg.StringColumn("target").From(wanted).AS("target")).FROM(wanted),
			pg.SELECT(pg.StringColumn("prerequisite_id").From(pre).AS("prerequisite_id")).FROM(r.CROSS_JOIN(pre)),
		),
	)
	bounded := pg.CTE("bounded").
		AS(
			pg.SELECT(pg.StringColumn("id").From(reachable).AS("id")).
				FROM(reachable).
				FETCH_FIRST(pg.IntExp(db.Param(ranking.MaxTopics + 1))).
				ROWS_ONLY(),
		)
	b := bounded.ALIAS("b")
	catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("").AS("t")
	catalogProjectedPrerequisites2 := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
	stmt2 := db.Materialized(
		pg.WITH_RECURSIVE(reachable, bounded)(
			pg.SELECT(
				pg.CAST(pg.StringColumn("id").From(b)).AS_TEXT(),
				pg.COALESCE(
					pg.AND(
						pg.NOT(catalogProjectedTopics.Tombstone),
						pg.StringExp(pg.BinaryOperator(catalogProjectedTopics.Metadata, pg.RawString("'status'"), "->>")).
							EQ(pg.RawString("'active'")),
					),
					pg.RawBool("FALSE"),
				),
				pg.CustomExpression(
					pg.Token("ARRAY"),
					pg.SELECT(catalogProjectedPrerequisites2.PrerequisiteID).
						FROM(catalogProjectedPrerequisites2).
						WHERE(
							pg.AND(
								catalogProjectedPrerequisites2.Generation.EQ(pg.IntExp(db.Param(generation))),
								catalogProjectedPrerequisites2.TopicID.EQ(pg.StringColumn("id").From(b)),
								pg.NOT(catalogProjectedPrerequisites2.Tombstone),
							),
						).
						ORDER_BY(catalogProjectedPrerequisites2.PrerequisiteID.ASC()).
						FETCH_FIRST(pg.IntExp(db.Param(ranking.MaxTopics+1))).
						ROWS_ONLY(),
				),
			).
				FROM(
					b.LEFT_JOIN(
						catalogProjectedTopics,
						pg.AND(
							catalogProjectedTopics.Generation.EQ(pg.IntExp(db.Param(generation))),
							catalogProjectedTopics.TopicID.EQ(pg.StringColumn("id").From(b)),
						),
					),
				).
				ORDER_BY(pg.StringColumn("id").From(b).ASC()),
		),
		"bounded",
	)
	rows, err := db.QueryRows(ctx, tx, stmt2)
	if err != nil {
		return nil, nil, fmt.Errorf("read study scope: %w", err)
	}
	defer rows.Close()
	scope := make(map[string]ranking.Topic)
	ids := make([]string, 0, len(targets))
	var missing bool
	for rows.Next() {
		if len(ids) == ranking.MaxTopics {
			return nil, nil, ErrStudyScopeLimit
		}
		var id string
		var active bool
		var prerequisites []string
		if err := rows.Scan(&id, &active, &prerequisites); err != nil {
			return nil, nil, err
		}
		missing = missing || !active
		scope[id], ids = ranking.Topic{
			Prerequisites: prerequisites,
		}, append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if missing {
		return nil, nil, ErrNotFound
	}

	return scope, ids, nil
}
