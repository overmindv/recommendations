package resources

import (
	"context"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/diagnostic"
	"github.com/overmindv/recommendations/internal/mastery"
	"github.com/overmindv/recommendations/internal/planner"
)

const diagnosticPerTopic = diagnostic.MaxCandidates / diagnostic.MaxTopics
const retentionCandidates = 32

func (e *Eligibility) SelectDiagnostic(ctx context.Context, actor string, targets []string, budget int) (diagnostic.Selection, error) {
	scope, candidates, err := e.eligibleTaskCandidates(ctx, actor, targets, budget, diagnostic.MaxTopics-len(targets), diagnosticPerTopic)
	if err != nil {
		return diagnostic.Selection{}, err
	}

	return diagnostic.Select(scope, candidates, budget)
}

func (e *Eligibility) SelectRetentionTask(ctx context.Context, actor, topic string, budget int) (*mastery.ReviewTask, error) {
	scope, candidates, err := e.eligibleTaskCandidates(ctx, actor, []string{topic}, budget, 0, retentionCandidates)
	if err != nil {
		return nil, err
	}
	selection, err := diagnostic.Select(scope, candidates, budget)
	if err != nil || len(selection.Tasks) == 0 {
		return nil, err
	}
	task := selection.Tasks[0]

	return &mastery.ReviewTask{
		TaskID:    task.TaskID,
		VersionID: task.VersionID,
		Minutes:   task.Minutes,
	}, nil
}

func (e *Eligibility) eligibleTaskCandidates(ctx context.Context, actor string, targets []string, budget, prerequisites, limit int) (diagnostic.Scope, []diagnostic.Candidate, error) {
	if !planner.ValidID(actor) || budget < 1 || budget > diagnostic.MaxMinutes ||
		len(targets) < 1 || len(targets) > diagnostic.MaxTopics {
		return diagnostic.Scope{}, nil, diagnostic.ErrInvalidSelection
	}
	for _, id := range targets {
		if !planner.ValidID(id) {
			return diagnostic.Scope{}, nil, diagnostic.ErrInvalidSelection
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	scope, candidates, err := e.diagnostic.diagnosticCandidates(ctx, targets, budget, prerequisites, limit)
	if err != nil {
		return diagnostic.Scope{}, nil, ErrUnavailable
	}
	if len(scope.Targets) != len(targets) {
		return diagnostic.Scope{}, nil, diagnostic.ErrTopicUnavailable
	}
	seen := make(map[VersionKey]bool, len(candidates))
	keys := make([]VersionKey, 0, len(candidates))
	for _, row := range candidates {
		key := VersionKey{row.TaskID, row.VersionID}
		if !seen[key] {
			keys = append(keys, key)
			seen[key] = true
		}
	}
	available, err := e.check(ctx, func(ctx context.Context, keys []VersionKey) (map[VersionKey]bool, error) {
		return e.diagnosticCheck(ctx, actor, keys)
	}, keys)
	if err != nil {
		return diagnostic.Scope{}, nil, err
	}
	eligible := candidates[:0]
	for _, row := range candidates {
		if available[VersionKey{row.TaskID, row.VersionID}] {
			eligible = append(eligible, row)
		}
	}

	return scope, eligible, nil
}

func (e *Eligibility) CheckDiagnostic(ctx context.Context, tasks []diagnostic.Candidate) error {
	keys := make([]lookupKey, 0, len(tasks))
	for _, row := range tasks {
		keys = append(keys, lookupKey{
			VersionKey: VersionKey{row.TaskID, row.VersionID},
			TopicID:    row.TopicID,
		})
	}
	available, err := e.verified(ctx, Tasks, keys, false)
	if err != nil {
		return err
	}
	if len(available) != len(keys) {
		return diagnostic.ErrTaskUnavailable
	}

	return nil
}

func (s *Store) diagnosticCandidates(ctx context.Context, targets []string, budget, prerequisites, limit int) (diagnostic.Scope, []diagnostic.Candidate, error) {
	if err := s.readyOrigin(ctx, Tasks); err != nil {
		return diagnostic.Scope{}, nil, err
	}
	catalogProjectionState := table.CatalogProjectionState.FromSchema("")
	graph := pg.CTE("graph").
		AS(
			pg.SELECT(catalogProjectionState.ActiveGeneration.AS("generation")).
				FROM(catalogProjectionState).
				WHERE(catalogProjectionState.Singleton.AND(catalogProjectionState.ActiveGeneration.GT(pg.RawInt("0")))).
				LIMIT(1),
		)
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("")
	activeTasks := pg.CTE("active_tasks").
		AS(
			pg.SELECT(resourceProjectionCheckpoints.ActiveGeneration.AS("active_generation")).
				FROM(resourceProjectionCheckpoints).
				WHERE(
					pg.AND(
						resourceProjectionCheckpoints.Origin.EQ(pg.RawString("'tasks'")),
						resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0")),
					),
				).
				LIMIT(1),
		)
	g := graph.ALIAS("g")
	wanted := pg.LATERAL(pg.SELECT(pg.Func(
		"unnest",
		pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(targets)).AS("uuid[]")),
	).AS("id"))).
		AS("wanted")
	catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("")
	t := pg.LATERAL(
		pg.SELECT(catalogProjectedTopics.TopicID.AS("topic_id")).
			FROM(catalogProjectedTopics).
			WHERE(
				pg.AND(
					catalogProjectedTopics.Generation.EQ(pg.IntegerColumn("generation").From(g)),
					catalogProjectedTopics.TopicID.EQ(pg.StringColumn("id").From(wanted)),
					pg.NOT(catalogProjectedTopics.Tombstone),
					pg.StringExp(pg.BinaryOperator(catalogProjectedTopics.Metadata, pg.RawString("'status'"), "->>")).
						EQ(pg.RawString("'active'")),
				),
			).
			LIMIT(1),
	).
		AS("t")
	targets2 := pg.CTE("targets").
		AS(pg.SELECT(pg.StringColumn("topic_id").From(t).AS("topic_id")).FROM(g.CROSS_JOIN(wanted).CROSS_JOIN(t)))
	t2 := targets2.ALIAS("t")
	g2 := graph.ALIAS("g")
	catalogProjectedPrerequisites := table.CatalogProjectedPrerequisites.FromSchema("").AS("e")
	catalogProjectedTopics2 := table.CatalogProjectedTopics.FromSchema("").AS("p")
	next := pg.LATERAL(
		pg.SELECT(catalogProjectedPrerequisites.PrerequisiteID.AS("topic_id")).
			FROM(catalogProjectedPrerequisites).
			WHERE(
				pg.AND(
					catalogProjectedPrerequisites.Generation.EQ(pg.IntegerColumn("generation").From(g2)),
					catalogProjectedPrerequisites.TopicID.EQ(pg.StringColumn("topic_id").From(t2)),
					pg.NOT(catalogProjectedPrerequisites.Tombstone),
					catalogProjectedPrerequisites.PrerequisiteID.NOT_EQ(pg.ALL(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(targets)).AS("uuid[]")))),
					pg.WRAP(
						pg.SELECT(pg.RawInt("1")).
							FROM(catalogProjectedTopics2).
							WHERE(
								pg.AND(
									catalogProjectedTopics2.Generation.EQ(pg.IntegerColumn("generation").From(g2)),
									catalogProjectedTopics2.TopicID.EQ(catalogProjectedPrerequisites.PrerequisiteID),
									pg.NOT(catalogProjectedTopics2.Tombstone),
									pg.StringExp(pg.BinaryOperator(catalogProjectedTopics2.Metadata, pg.RawString("'status'"), "->>")).
										EQ(pg.RawString("'active'")),
								),
							).
							LIMIT(1),
					).
						IS_NOT_NULL(),
				),
			).
			ORDER_BY(catalogProjectedPrerequisites.PrerequisiteID.ASC()).
			FETCH_FIRST(pg.IntExp(db.Param(prerequisites))).
			ROWS_ONLY(),
	).
		AS("next")
	prerequisites2 := pg.CTE("prerequisites").
		AS(
			pg.SELECT(pg.StringColumn("topic_id").From(next).AS("topic_id")).
				DISTINCT().
				FROM(t2.CROSS_JOIN(g2).CROSS_JOIN(next)).
				ORDER_BY(pg.StringColumn("topic_id").From(next).ASC()).
				FETCH_FIRST(pg.IntExp(db.Param(prerequisites))).
				ROWS_ONLY(),
		)
	topics := pg.CTE("topics").
		AS(
			pg.UNION_ALL(
				pg.SELECT(pg.StringColumn("topic_id").From(targets2).AS("topic_id"), pg.RawBool("TRUE").AS("target")).FROM(targets2),
				pg.SELECT(pg.StringColumn("topic_id").From(prerequisites2).AS("topic_id"), pg.RawBool("FALSE")).FROM(prerequisites2),
			),
		)
	t3 := topics.ALIAS("t")
	a := activeTasks.ALIAS("a")
	resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("m")
	r := pg.LATERAL(
		pg.SELECT(
			resourceProjectionTopics.ResourceID.AS("resource_id"),
			resourceProjectionTopics.DiagnosticMinutes.AS("diagnostic_minutes"),
		).
			FROM(resourceProjectionTopics).
			WHERE(
				pg.AND(
					resourceProjectionTopics.Origin.EQ(pg.RawString("'tasks'")),
					resourceProjectionTopics.Generation.EQ(pg.IntegerColumn("active_generation").From(a)),
					resourceProjectionTopics.TopicID.EQ(pg.StringColumn("topic_id").From(t3)),
					resourceProjectionTopics.DiagnosticMinutes.BETWEEN(pg.RawInt("1"), pg.CAST(db.Param(budget)).AS_SMALLINT()),
				),
			).
			ORDER_BY(
				resourceProjectionTopics.DiagnosticMinutes.ASC(),
				resourceProjectionTopics.Weight.DESC(),
				resourceProjectionTopics.ResourceID.ASC(),
			).
			FETCH_FIRST(pg.IntExp(db.Param(limit))).
			ROWS_ONLY(),
	).
		AS("r")
	resourceProjectionItems := table.ResourceProjectionItems.FromSchema("")
	i := pg.LATERAL(
		pg.SELECT(resourceProjectionItems.RevisionID.AS("revision_id")).
			FROM(resourceProjectionItems).
			WHERE(
				pg.AND(
					resourceProjectionItems.Origin.EQ(pg.RawString("'tasks'")),
					resourceProjectionItems.Generation.EQ(pg.IntegerColumn("active_generation").From(a)),
					resourceProjectionItems.ResourceID.EQ(pg.StringColumn("resource_id").From(r)),
					pg.CAST(
						pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'EstimatedMinutes'"), "->>")),
					).
						AS_INTEGER().
						EQ(pg.IntegerColumn("diagnostic_minutes").From(r)),
				),
			).
			LIMIT(1),
	).
		AS("i")
	stmt := pg.WITH(
		graph,
		activeTasks,
		targets2,
		prerequisites2,
		topics,
	)(pg.SELECT(pg.CAST(pg.StringColumn("topic_id").From(t3)).AS_TEXT(), pg.BoolColumn("target").From(t3), pg.CAST(pg.StringColumn("resource_id").From(r)).AS_TEXT(), pg.CAST(pg.StringColumn("revision_id").From(i)).AS_TEXT(), pg.IntegerColumn("diagnostic_minutes").From(r)).FROM(t3.CROSS_JOIN(a).LEFT_JOIN(r, pg.RawBool("TRUE")).LEFT_JOIN(i, pg.RawBool("TRUE"))))
	rows, err := db.QueryRows(ctx, s.pool, stmt)
	if err != nil {
		return diagnostic.Scope{}, nil, fmt.Errorf("look up diagnostic candidates: %w", err)
	}
	defer rows.Close()
	var scope diagnostic.Scope
	var candidates []diagnostic.Candidate
	seen := make(map[string]bool)
	for rows.Next() {
		var topic string
		var target bool
		var id, revision *string
		var minutes *int
		if err := rows.Scan(&topic, &target, &id, &revision, &minutes); err != nil {
			return diagnostic.Scope{}, nil, err
		}
		if !seen[topic] {
			if target {
				scope.Targets = append(scope.Targets, topic)
			} else {
				scope.Prerequisites = append(scope.Prerequisites, topic)
			}
			seen[topic] = true
		}
		if id != nil && revision != nil && minutes != nil {
			candidates = append(candidates, diagnostic.Candidate{
				TaskID:    *id,
				VersionID: *revision,
				TopicID:   topic,
				Minutes:   *minutes,
			})
		}
	}

	return scope, candidates, rows.Err()
}
