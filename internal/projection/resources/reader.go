package resources

import (
	"context"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
)

func (s *Store) Ready(ctx context.Context) error {
	var ready bool
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("")
	catalogProjectionState := table.CatalogProjectionState.FromSchema("")
	stmt := pg.SELECT(
		pg.AND(
			pg.BoolExp(
				pg.WRAP(
					pg.SELECT(pg.COUNT(pg.STAR).EQ(pg.RawInt("2"))).
						FROM(resourceProjectionCheckpoints).
						WHERE(resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0"))),
				),
			),
			pg.EXISTS(
				pg.SELECT(pg.RawInt("1")).
					FROM(catalogProjectionState).
					WHERE(catalogProjectionState.Singleton.AND(catalogProjectionState.ActiveGeneration.GT(pg.RawInt("0")))),
			),
		),
	)
	err := db.QueryRow(ctx, s.pool, stmt).Scan(&ready)
	if err != nil || !ready {
		return ErrUnavailable
	}

	return nil
}

func (s *Store) lookup(ctx context.Context, origin Origin, keys []lookupKey) (map[VersionKey]Candidate, error) {

	ids, versions, topics := make([]string, 0, len(keys)), make([]string, 0, len(keys)), make([]string, 0, len(keys))
	for _, key := range keys {
		if !planner.ValidID(key.ID) || !planner.ValidID(key.RevisionID) ||
			(key.TopicID != "" && !planner.ValidID(key.TopicID)) {
			return nil, errInvalidPage
		}
		ids, versions, topics = append(ids, key.ID), append(versions, key.RevisionID), append(topics, key.TopicID)
	}
	if err := s.readyOrigin(ctx, origin); err != nil {
		return nil, err
	}
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("").AS("a")
	graph := table.CatalogProjectionState.FromSchema("").AS("graph")
	wanted := pg.LATERAL(
		pg.SELECT(
			pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(ids)).AS("uuid[]"))).AS("id"),
			pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(versions)).AS("uuid[]"))).AS("version"),
			pg.Func("unnest", pg.CAST(db.Param(topics)).AS_TEXT_ARRAY()).AS("topic"),
		),
	).
		AS("wanted")
	resourceProjectionItems := table.ResourceProjectionItems.FromSchema("").AS("i")
	resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("t")
	top := table.CatalogProjectedTopics.FromSchema("").AS("top")
	r := pg.LATERAL(
		pg.SELECT(
			resourceProjectionItems.ResourceID.AS("resource_id"),
			resourceProjectionItems.RevisionID.AS("revision_id"),
			resourceProjectionItems.Metadata.AS("metadata"),
		).
			FROM(resourceProjectionItems).
			WHERE(
				pg.AND(
					resourceProjectionItems.Origin.EQ(resourceProjectionCheckpoints.Origin),
					resourceProjectionItems.Generation.EQ(resourceProjectionCheckpoints.ActiveGeneration),
					resourceProjectionItems.ResourceID.EQ(pg.StringColumn("id").From(wanted)),
					resourceProjectionItems.RevisionID.EQ(pg.StringColumn("version").From(wanted)),
					pg.EXISTS(
						pg.SELECT(pg.RawInt("1")).
							FROM(
								resourceProjectionTopics.INNER_JOIN(
									top,
									top.Generation.EQ(graph.ActiveGeneration).AND(top.TopicID.EQ(resourceProjectionTopics.TopicID)),
								),
							).
							WHERE(
								pg.AND(
									resourceProjectionTopics.Origin.EQ(resourceProjectionItems.Origin),
									resourceProjectionTopics.Generation.EQ(resourceProjectionItems.Generation),
									resourceProjectionTopics.ResourceID.EQ(resourceProjectionItems.ResourceID),
									pg.OR(
										pg.StringColumn("topic").From(wanted).EQ(pg.RawString("''")),
										resourceProjectionTopics.TopicID.EQ(pg.CAST(pg.NULLIF(
											pg.StringColumn("topic").From(wanted),
											pg.RawString("''"),
										)).AS_UUID()),
									),
									pg.NOT(top.Tombstone),
									pg.StringExp(pg.BinaryOperator(top.Metadata, pg.RawString("'status'"), "->>")).
										EQ(pg.RawString("'active'")),
								),
							),
					),
				),
			).
			LIMIT(1),
	).
		AS("r")
	stmt := pg.SELECT(
		pg.CAST(pg.StringColumn("resource_id").From(r)).AS_TEXT(),
		pg.CAST(pg.StringColumn("revision_id").From(r)).AS_TEXT(),
		pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Title'"), "->>")),
		pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Type'"), "->>")),
		pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Difficulty'"), "->>")),
		pg.CAST(pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'EstimatedMinutes'"), "->>"))).
			AS_INTEGER(),
	).
		FROM(resourceProjectionCheckpoints.CROSS_JOIN(graph).CROSS_JOIN(wanted).INNER_JOIN(r, pg.RawBool("TRUE"))).
		WHERE(
			pg.AND(
				resourceProjectionCheckpoints.Origin.EQ(pg.StringExp(db.Param(origin))),
				graph.Singleton,
				graph.ActiveGeneration.GT(pg.RawInt("0")),
			),
		)
	rows, err := db.QueryRows(ctx, s.pool, stmt)
	if err != nil {
		return nil, fmt.Errorf("look up projected resources: %w", err)
	}
	byKey := make(map[VersionKey]Candidate, len(keys))
	defer rows.Close()
	for rows.Next() {
		candidate, err := scanCandidate(rows)
		if err != nil {
			return nil, err
		}
		byKey[candidate.Key] = candidate
	}

	return byKey, rows.Err()
}

func (s *Store) readyOrigin(ctx context.Context, origin Origin) error {
	var ready bool
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("")
	catalogProjectionState := table.CatalogProjectionState.FromSchema("")
	stmt := pg.SELECT(
		pg.AND(
			pg.EXISTS(
				pg.SELECT(pg.RawInt("1")).
					FROM(resourceProjectionCheckpoints).
					WHERE(
						pg.AND(
							resourceProjectionCheckpoints.Origin.EQ(pg.StringExp(db.Param(origin))),
							resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0")),
						),
					),
			),
			pg.EXISTS(
				pg.SELECT(pg.RawInt("1")).
					FROM(catalogProjectionState).
					WHERE(catalogProjectionState.Singleton.AND(catalogProjectionState.ActiveGeneration.GT(pg.RawInt("0")))),
			),
		),
	)
	err := db.QueryRow(ctx, s.pool, stmt).Scan(&ready)
	if err != nil {
		return fmt.Errorf("check active resource generation: %w", err)
	}
	if !ready {
		return errNotReady
	}

	return nil
}

func (s *Store) materials(ctx context.Context, topics []string) ([]Candidate, error) {

	for _, id := range topics {
		if !planner.ValidID(id) {
			return nil, errInvalidPage
		}
	}
	if err := s.readyOrigin(ctx, Content); err != nil {
		return nil, err
	}
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("").AS("a")
	graph := table.CatalogProjectionState.FromSchema("").AS("graph")
	wantedValues := pg.SELECT(pg.Func(
		"unnest",
		pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]")),
	).AS("topic_id")).AsTable("wanted_values")
	wanted := pg.LATERAL(
		pg.SELECT(pg.StringColumn("topic_id").From(wantedValues).AS("topic_id"), pg.ROW_NUMBER().OVER().AS("position")).
			FROM(wantedValues),
	).
		AS("wanted")
	top := table.CatalogProjectedTopics.FromSchema("").AS("top")
	resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("t")
	matched := pg.LATERAL(
		pg.SELECT(resourceProjectionTopics.ResourceID.AS("resource_id"), resourceProjectionTopics.Weight.AS("weight")).
			FROM(resourceProjectionTopics).
			WHERE(
				pg.AND(
					resourceProjectionTopics.Origin.EQ(resourceProjectionCheckpoints.Origin),
					resourceProjectionTopics.Generation.EQ(resourceProjectionCheckpoints.ActiveGeneration),
					resourceProjectionTopics.TopicID.EQ(pg.StringColumn("topic_id").From(wanted)),
				),
			).
			ORDER_BY(resourceProjectionTopics.Weight.DESC(), resourceProjectionTopics.ResourceID.ASC()).
			FETCH_FIRST(pg.IntExp(db.Param(maxPerTopic))).
			ROWS_ONLY(),
	).
		AS("matched")
	resourceProjectionItems := table.ResourceProjectionItems.FromSchema("").AS("r")
	stmt := pg.SELECT(
		pg.CAST(resourceProjectionItems.ResourceID).AS_TEXT(),
		pg.CAST(resourceProjectionItems.RevisionID).AS_TEXT(),
		pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'Title'"), "->>")),
		pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'Type'"), "->>")),
		pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'Difficulty'"), "->>")),
		pg.CAST(pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'EstimatedMinutes'"), "->>"))).
			AS_INTEGER(),
	).
		FROM(
			resourceProjectionCheckpoints.CROSS_JOIN(graph).
				CROSS_JOIN(wanted).
				INNER_JOIN(top, top.TopicID.EQ(pg.StringColumn("topic_id").From(wanted))).
				INNER_JOIN(matched, pg.RawBool("TRUE")).
				INNER_JOIN(
					resourceProjectionItems,
					pg.AND(
						resourceProjectionItems.Origin.EQ(resourceProjectionCheckpoints.Origin),
						resourceProjectionItems.Generation.EQ(resourceProjectionCheckpoints.ActiveGeneration),
						resourceProjectionItems.ResourceID.EQ(pg.StringColumn("resource_id").From(matched)),
					),
				),
		).
		WHERE(
			pg.AND(
				resourceProjectionCheckpoints.Origin.EQ(pg.RawString("'content'")),
				graph.Singleton,
				resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0")),
				top.Generation.EQ(graph.ActiveGeneration),
				pg.NOT(top.Tombstone),
				pg.StringExp(pg.BinaryOperator(top.Metadata, pg.RawString("'status'"), "->>")).EQ(pg.RawString("'active'")),
			),
		).
		ORDER_BY(
			pg.IntegerColumn("position").From(wanted).ASC(),
			pg.IntegerColumn("weight").From(matched).DESC(),
			resourceProjectionItems.ResourceID.ASC(),
		)
	rows, err := db.QueryRows(ctx, s.pool, stmt)
	if err != nil {
		return nil, fmt.Errorf("list projected materials: %w", err)
	}

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Candidate, error) { return scanCandidate(row) })
}

func scanCandidate(row pgx.Row) (Candidate, error) {
	var candidate Candidate
	err := row.Scan(&candidate.Key.ID, &candidate.Key.RevisionID, &candidate.Title, &candidate.Type,
		&candidate.Difficulty, &candidate.EstimatedMinutes)

	return candidate, err
}
