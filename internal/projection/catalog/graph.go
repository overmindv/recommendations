package catalog

import (
	"context"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

type graph struct {
	nodes    map[[16]byte]int
	outgoing [][]int
	incoming []int
}

func (g *graph) node(id [16]byte) int {
	if i, exists := g.nodes[id]; exists {
		return i
	}
	i := len(g.outgoing)
	g.nodes[id] = i
	g.outgoing = append(g.outgoing, nil)
	g.incoming = append(g.incoming, 0)

	return i
}

func (g *graph) add(source, target [16]byte) {
	i, j := g.node(source), g.node(target)
	g.outgoing[i] = append(g.outgoing[i], j)
	g.incoming[j]++
}

func (g *graph) acyclic() bool {
	queue := make([]int, 0, len(g.incoming))
	for i, degree := range g.incoming {
		if degree == 0 {
			queue = append(queue, i)
		}
	}
	for head := 0; head < len(queue); head++ {
		for _, next := range g.outgoing[queue[head]] {
			g.incoming[next]--
			if g.incoming[next] == 0 {
				queue = append(queue, next)
			}
		}
	}

	return len(queue) == len(g.incoming)
}

func validateGraph(ctx context.Context, tx pgx.Tx, generation int64) error {
	catalogProjectedPrerequisites := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
	catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("").AS("t")
	catalogProjectedTopics2 := table.CatalogProjectedTopics.FromSchema("").AS("p")
	stmt := pg.SELECT(
		catalogProjectedPrerequisites.TopicID,
		catalogProjectedPrerequisites.PrerequisiteID,
		catalogProjectedTopics.TopicID.IS_NULL().OR(catalogProjectedTopics2.TopicID.IS_NULL()),
	).
		FROM(
			catalogProjectedPrerequisites.LEFT_JOIN(
				catalogProjectedTopics,
				pg.AND(
					catalogProjectedTopics.Generation.EQ(catalogProjectedPrerequisites.Generation),
					catalogProjectedTopics.TopicID.EQ(catalogProjectedPrerequisites.TopicID),
				),
			).
				LEFT_JOIN(
					catalogProjectedTopics2,
					pg.AND(
						catalogProjectedTopics2.Generation.EQ(catalogProjectedPrerequisites.Generation),
						catalogProjectedTopics2.TopicID.EQ(catalogProjectedPrerequisites.PrerequisiteID),
					),
				),
		).
		WHERE(
			pg.AND(
				catalogProjectedPrerequisites.Generation.EQ(pg.IntExp(db.Param(generation))),
				pg.NOT(catalogProjectedPrerequisites.Tombstone),
				pg.OR(
					catalogProjectedTopics.TopicID.IS_NULL(),
					catalogProjectedTopics2.TopicID.IS_NULL(),
					pg.NOT(catalogProjectedTopics.Tombstone.OR(catalogProjectedTopics2.Tombstone)),
				),
			),
		).
		FETCH_FIRST(pg.IntExp(db.Param(maxGraphEdges + 1))).
		ROWS_ONLY()
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	g := graph{
		nodes: make(map[[16]byte]int),
	}
	n := 0
	for rows.Next() {
		n++
		if n > maxGraphEdges {
			return invalid("too_many_live_edges")
		}
		var from, to pgtype.UUID
		var missing bool
		if err := rows.Scan(&from, &to, &missing); err != nil {
			return err
		}
		if missing {
			return invalid("missing_prerequisite_topic")
		}
		g.add(from.Bytes, to.Bytes)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !g.acyclic() {
		return invalid("prerequisite_cycle")
	}

	return nil
}

func validateEdges(ctx context.Context, tx pgx.Tx, generation int64, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, event := range events {
		catalogProjectedPrerequisites := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
		catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("").AS("t")
		catalogProjectedTopics2 := table.CatalogProjectedTopics.FromSchema("").AS("p")
		edge := pg.CTE("edge").
			AS(
				pg.SELECT(
					catalogProjectedPrerequisites.PrerequisiteID.AS("prerequisite_id"),
					catalogProjectedTopics.TopicID.IS_NULL().OR(catalogProjectedTopics2.TopicID.IS_NULL()).AS("missing"),
					pg.NOT(catalogProjectedTopics.Tombstone.OR(catalogProjectedTopics2.Tombstone)).AS("live"),
				).
					FROM(
						catalogProjectedPrerequisites.LEFT_JOIN(
							catalogProjectedTopics,
							pg.AND(
								catalogProjectedTopics.Generation.EQ(catalogProjectedPrerequisites.Generation),
								catalogProjectedTopics.TopicID.EQ(catalogProjectedPrerequisites.TopicID),
							),
						).
							LEFT_JOIN(
								catalogProjectedTopics2,
								pg.AND(
									catalogProjectedTopics2.Generation.EQ(catalogProjectedPrerequisites.Generation),
									catalogProjectedTopics2.TopicID.EQ(catalogProjectedPrerequisites.PrerequisiteID),
								),
							),
					).
					WHERE(
						pg.AND(
							catalogProjectedPrerequisites.Generation.EQ(pg.IntExp(db.Param(generation))),
							catalogProjectedPrerequisites.TopicID.EQ(pg.StringExp(db.Param(event.Record.TopicID))),
							catalogProjectedPrerequisites.PrerequisiteID.EQ(pg.StringExp(db.Param(event.Record.PrerequisiteID))),
							pg.NOT(catalogProjectedPrerequisites.Tombstone),
						),
					),
			)
		walk := pg.CTE("walk", pg.StringColumn("id"))
		w := walk.ALIAS("w")
		catalogProjectedPrerequisites2 := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
		catalogProjectedTopics3 := table.CatalogProjectedTopics.FromSchema("").AS("p")
		walk.AS(
			pg.UNION(
				pg.SELECT(pg.StringColumn("prerequisite_id").From(edge).AS("prerequisite_id")).
					FROM(edge).
					WHERE(pg.BoolColumn("live").From(edge).AND(pg.NOT(pg.BoolColumn("missing").From(edge)))),
				pg.SELECT(catalogProjectedPrerequisites2.PrerequisiteID.AS("prerequisite_id")).
					FROM(
						w.INNER_JOIN(
							catalogProjectedPrerequisites2,
							pg.AND(
								catalogProjectedPrerequisites2.Generation.EQ(pg.IntExp(db.Param(generation))),
								catalogProjectedPrerequisites2.TopicID.EQ(pg.StringColumn("id").From(w)),
								pg.NOT(catalogProjectedPrerequisites2.Tombstone),
							),
						).
							INNER_JOIN(
								catalogProjectedTopics3,
								pg.AND(
									catalogProjectedTopics3.Generation.EQ(pg.IntExp(db.Param(generation))),
									catalogProjectedTopics3.TopicID.EQ(catalogProjectedPrerequisites2.PrerequisiteID),
									pg.NOT(catalogProjectedTopics3.Tombstone),
								),
							),
					).
					WHERE(pg.StringColumn("id").From(w).NOT_EQ(pg.StringExp(db.Param(event.Record.TopicID)))),
			),
		)
		stmt := pg.WITH_RECURSIVE(edge, walk)(
			pg.SELECT(
				pg.COALESCE(pg.WRAP(pg.SELECT(pg.BoolColumn("missing").From(edge)).FROM(edge)), pg.RawBool("FALSE")),
				pg.EXISTS(
					pg.SELECT(pg.RawInt("1")).
						FROM(walk).
						WHERE(pg.StringColumn("id").From(walk).EQ(pg.StringExp(db.Param(event.Record.TopicID)))),
				),
			),
		)
		db.Queue(batch, stmt)
	}
	results := tx.SendBatch(ctx, batch)
	defer func() { _ = results.Close() }()
	for _, event := range events {
		var missing, cycle bool
		if err := results.QueryRow().Scan(&missing, &cycle); err != nil {
			return err
		}
		if missing {
			return markRejected(invalid("missing_prerequisite_topic"), event.Revision, event.ID)
		}
		if cycle {
			return markRejected(invalid("prerequisite_cycle"), event.Revision, event.ID)
		}
	}

	return results.Close()
}
