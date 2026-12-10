package resources

import (
	"context"
	"fmt"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/planner"
	"github.com/overmindv/recommendations/internal/ranking"
	"golang.org/x/sync/errgroup"
)

const studyPerTopic = 10

type StudySource struct {
	eligibility *Eligibility
	recent      time.Duration
}

func NewStudySource(eligibility *Eligibility, recent time.Duration) *StudySource {
	return &StudySource{
		eligibility: eligibility,
		recent:      recent,
	}
}

func (s *StudySource) StudyAlternativeAvailable(ctx context.Context, resource ranking.ResourceKey) bool {
	if s.eligibility == nil || !planner.ValidID(resource.ID) || !planner.ValidID(resource.RevisionID) {
		return false
	}
	var owner availabilitySource
	switch resource.Kind {
	case ranking.Theory:
		owner = s.eligibility.content
	case ranking.Practice:
		owner = s.eligibility.tasks
	default:
		return false
	}
	if owner == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	key := VersionKey{
		ID:         resource.ID,
		RevisionID: resource.RevisionID,
	}
	confirmed, err := s.eligibility.check(ctx, owner.Available, []VersionKey{key})

	return err == nil && confirmed[key]
}

type studyCandidate struct {
	planner.StudyResource
	origin Origin
	key    VersionKey
}

func (s *StudySource) StudyResources(ctx context.Context, actor, goal string, topics []string) ([]planner.StudyResource, error) {
	if s.eligibility == nil || s.eligibility.diagnostic == nil ||
		!planner.ValidID(actor) || !planner.ValidID(goal) || len(topics) < 1 || len(topics) > ranking.MaxTopics ||
		s.recent < time.Hour || s.recent > 30*24*time.Hour {
		return nil, ErrUnavailable
	}
	for _, topic := range topics {
		if !planner.ValidID(topic) {
			return nil, ErrUnavailable
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	e := s.eligibility
	choices, err := s.read(ctx, actor, goal, topics)
	if err != nil {
		return nil, fmt.Errorf("read study candidates: %w", err)
	}
	tasks, materials := studyKeys(choices)
	var taskVersions, materialVersions, unseen map[VersionKey]bool
	group, requestCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		var err error
		taskVersions, err = e.check(requestCtx, e.tasks.Available, tasks)

		return err
	})
	group.Go(func() error {
		var err error
		materialVersions, err = e.check(requestCtx, e.content.Available, materials)

		return err
	})
	group.Go(func() error {
		var err error
		unseen, err = e.check(requestCtx, func(ctx context.Context, keys []VersionKey) (map[VersionKey]bool, error) {
			return e.diagnosticCheck(ctx, actor, keys)
		}, tasks)

		return err
	})
	if err := group.Wait(); err != nil {
		return nil, err
	}
	result := make([]planner.StudyResource, 0, len(choices))
	for _, row := range choices {
		c := row.StudyResource
		if row.origin == Content {
			c.Available = materialVersions[row.key]
			result = append(result, c)

			continue
		}
		if c.DueReview {
			c.Available = taskVersions[row.key] && unseen[row.key]
			result = append(result, c)

			continue
		}
		c.Available = taskVersions[row.key]
		result = append(result, c)
		if c.Available && unseen[row.key] && !c.Recent && !c.AlreadySolved {
			c.IndependentCheck = true
			result = append(result, c)
		}
	}
	if len(result) > ranking.MaxCandidates {
		return nil, ErrUnavailable
	}

	return result, nil
}

func studyKeys(choices []studyCandidate) ([]VersionKey, []VersionKey) {
	tasks, materials := make([]VersionKey, 0, len(choices)/2), make([]VersionKey, 0, len(choices)/2)
	seen := make(map[struct {
		Origin
		VersionKey
	}]bool)
	for _, row := range choices {
		if row.AlreadySolved || row.Recent || row.Minutes == 0 {
			continue
		}
		key := struct {
			Origin
			VersionKey
		}{row.origin, row.key}
		if seen[key] {
			continue
		}
		seen[key] = true
		if row.origin == Tasks {
			tasks = append(tasks, row.key)
		} else {
			materials = append(materials, row.key)
		}
	}

	return tasks, materials
}

func (s *StudySource) read(ctx context.Context, actor, goal string, topics []string) ([]studyCandidate, error) {
	var result []studyCandidate
	err := pgx.BeginTxFunc(ctx, s.eligibility.diagnostic.pool,
		pgx.TxOptions{
			AccessMode: pgx.ReadOnly,
			IsoLevel:   pgx.RepeatableRead,
		}, func(tx pgx.Tx) error {
			var now time.Time
			var ready, active bool
			resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("")
			state := table.CatalogProjectionState.FromSchema("").AS("state")
			wanted := pg.LATERAL(
				pg.SELECT(pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]"))).AS("topic_id")),
			).
				AS("wanted")
			catalogProjectedTopics := table.CatalogProjectedTopics.FromSchema("").AS("t")
			active2 := pg.LATERAL(
				pg.SELECT(pg.RawInt("1")).
					FROM(catalogProjectedTopics).
					WHERE(
						pg.AND(
							catalogProjectedTopics.Generation.EQ(state.ActiveGeneration),
							catalogProjectedTopics.TopicID.EQ(pg.StringColumn("topic_id").From(wanted)),
							pg.NOT(catalogProjectedTopics.Tombstone),
							pg.StringExp(pg.BinaryOperator(catalogProjectedTopics.Metadata, pg.RawString("'status'"), "->>")).
								EQ(pg.RawString("'active'")),
						),
					).
					LIMIT(1),
			).
				AS("active")
			stmt := pg.SELECT(
				db.StatementTimestamp(),
				pg.WRAP(
					pg.SELECT(pg.COUNT(pg.STAR).EQ(pg.RawInt("2"))).
						FROM(resourceProjectionCheckpoints).
						WHERE(resourceProjectionCheckpoints.ActiveGeneration.GT(pg.RawInt("0"))),
				),
				pg.WRAP(
					pg.SELECT(pg.COUNT(pg.STAR).EQ(pg.CARDINALITY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]"))))).
						FROM(state.CROSS_JOIN(wanted).INNER_JOIN(active2, pg.RawBool("TRUE"))).
						WHERE(state.Singleton),
				),
			)
			err := db.QueryRow(ctx, tx, stmt).Scan(&now, &ready, &active)
			if err != nil {
				return err
			}
			if !ready || !active {
				return ErrUnavailable
			}
			resourceProjectionCheckpoints2 := table.ResourceProjectionCheckpoints.FromSchema("")
			origins := pg.CTE("origins").
				AS(
					pg.SELECT(
						resourceProjectionCheckpoints2.Origin.AS("origin"),
						resourceProjectionCheckpoints2.ActiveGeneration.AS("active_generation"),
					).
						FROM(resourceProjectionCheckpoints2).
						WHERE(
							pg.AND(
								resourceProjectionCheckpoints2.Origin.IN(pg.RawString("'tasks'"), pg.RawString("'content'")),
								resourceProjectionCheckpoints2.ActiveGeneration.GT(pg.RawInt("0")),
							),
						).
						LIMIT(2),
				)
			w := pg.LATERAL(
				pg.SELECT(pg.Func("unnest", pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]"))).AS("topic_id")),
			).
				AS("w")
			c := origins.ALIAS("c")
			resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("t")
			matched := pg.LATERAL(
				pg.SELECT(resourceProjectionTopics.ResourceID.AS("resource_id")).
					FROM(resourceProjectionTopics).
					WHERE(
						pg.AND(
							resourceProjectionTopics.Origin.EQ(pg.StringColumn("origin").From(c)),
							resourceProjectionTopics.Generation.EQ(pg.IntegerColumn("active_generation").From(c)),
							resourceProjectionTopics.TopicID.EQ(pg.StringColumn("topic_id").From(w)),
						),
					).
					ORDER_BY(resourceProjectionTopics.Weight.DESC(), resourceProjectionTopics.ResourceID.ASC()).
					FETCH_FIRST(pg.IntExp(db.Param(studyPerTopic))).
					ROWS_ONLY(),
			).
				AS("matched")
			resourceProjectionItems := table.ResourceProjectionItems.FromSchema("").AS("r")
			resource := pg.LATERAL(
				pg.SELECT(
					resourceProjectionItems.ResourceID.AS("resource_id"),
					resourceProjectionItems.RevisionID.AS("revision_id"),
					resourceProjectionItems.Metadata.AS("metadata"),
				).
					FROM(resourceProjectionItems).
					WHERE(
						pg.AND(
							resourceProjectionItems.Origin.EQ(pg.StringColumn("origin").From(c)),
							resourceProjectionItems.Generation.EQ(pg.IntegerColumn("active_generation").From(c)),
							resourceProjectionItems.ResourceID.EQ(pg.StringColumn("resource_id").From(matched)),
							resourceProjectionItems.RevisionID.IS_NOT_NULL(),
							pg.CAST(
								pg.StringExp(pg.BinaryOperator(resourceProjectionItems.Metadata, pg.RawString("'EstimatedMinutes'"), "->>")),
							).
								AS_INTEGER().
								GT(pg.RawInt("0")),
						),
					).
					LIMIT(1),
			).
				AS("resource")
			selected := pg.CTE("selected").
				AS(
					pg.SELECT(
						pg.StringColumn("topic_id").From(w).AS("topic_id"),
						pg.StringColumn("origin").From(c).AS("origin"),
						pg.StringColumn("resource_id").From(resource).AS("resource_id"),
						pg.StringColumn("revision_id").From(resource).AS("revision_id"),
						pg.StringColumn("metadata").From(resource).AS("metadata"),
					).
						FROM(w.CROSS_JOIN(c).CROSS_JOIN(matched).INNER_JOIN(resource, pg.RawBool("TRUE"))),
				)
			r := selected.ALIAS("r")
			learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("").AS("o")
			solved := pg.LATERAL(
				pg.SELECT(pg.RawBool("TRUE").AS("present")).
					FROM(learningTaskOutcomes).
					WHERE(
						pg.AND(
							pg.StringColumn("origin").From(r).EQ(pg.RawString("'tasks'")),
							learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(actor))),
							learningTaskOutcomes.TaskID.EQ(pg.StringColumn("resource_id").From(r)),
							learningTaskOutcomes.Verdict.EQ(pg.RawString("'accepted'")),
							learningTaskOutcomes.GradedAt.LT_EQ(pg.TimestampzExp(db.Param(now))),
						),
					).
					LIMIT(1),
			).
				AS("solved")
			learningMaterialReads := table.LearningMaterialReads.FromSchema("").AS("m")
			materialRead := pg.LATERAL(
				pg.SELECT(pg.RawBool("TRUE").AS("present")).
					FROM(learningMaterialReads).
					WHERE(
						pg.AND(
							pg.StringColumn("origin").From(r).EQ(pg.RawString("'content'")),
							learningMaterialReads.LearnerID.EQ(pg.StringExp(db.Param(actor))),
							learningMaterialReads.MaterialID.EQ(pg.StringColumn("resource_id").From(r)),
							learningMaterialReads.RevisionID.EQ(pg.StringColumn("revision_id").From(r)),
						),
					).
					LIMIT(1),
			).
				AS("material_read")
			learningTaskOutcomes2 := table.LearningTaskOutcomes.FromSchema("").AS("o")
			recent2 := pg.LATERAL(
				pg.SELECT(pg.RawBool("TRUE").AS("present")).
					FROM(learningTaskOutcomes2).
					WHERE(
						pg.AND(
							pg.StringColumn("origin").From(r).EQ(pg.RawString("'tasks'")),
							learningTaskOutcomes2.LearnerID.EQ(pg.StringExp(db.Param(actor))),
							learningTaskOutcomes2.TaskID.EQ(pg.StringColumn("resource_id").From(r)),
							learningTaskOutcomes2.GradedAt.GT_EQ(pg.TimestampzExp(db.Param(now.Add(-s.recent)))),
							learningTaskOutcomes2.GradedAt.LT_EQ(pg.TimestampzExp(db.Param(now))),
						),
					).
					LIMIT(1),
			).
				AS("recent")
			runtime := pg.LATERAL(
				pg.SELECT(
					pg.Func(
						"jsonb_array_elements",
						pg.CASE().
							WHEN(
								pg.StringExp(
									pg.Func(
										"jsonb_typeof",
										pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Runtimes'"), "->"),
									),
								).
									EQ(pg.RawString("'array'")),
							).
							THEN(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Runtimes'"), "->")).
							ELSE(pg.StringExp(pg.CAST(pg.RawString("'[]'")).AS("jsonb"))),
					).
						AS("value"),
				),
			).
				AS("runtime")
			stmt2 := db.Materialized(
				pg.WITH(origins, selected)(
					pg.SELECT(
						pg.StringColumn("origin").From(r),
						pg.CAST(pg.StringColumn("topic_id").From(r)).AS_TEXT(),
						pg.CAST(pg.StringColumn("resource_id").From(r)).AS_TEXT(),
						pg.CAST(pg.StringColumn("revision_id").From(r)).AS_TEXT(),
						pg.CAST(
							pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'EstimatedMinutes'"), "->>")),
						).
							AS_INTEGER(),
						pg.COALESCE(
							pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Difficulty'"), "->>")),
							pg.RawString("''"),
						),
						pg.CustomExpression(
							pg.Token("ARRAY"),
							pg.SELECT(pg.StringExp(pg.BinaryOperator(pg.StringColumn("value").From(runtime), pg.RawString("'ID'"), "->>"))).
								FROM(runtime),
						),
						pg.COALESCE(pg.BoolColumn("present").From(solved), pg.BoolColumn("present").From(materialRead), pg.RawBool("FALSE")),
						pg.COALESCE(pg.BoolColumn("present").From(recent2), pg.RawBool("FALSE")),
					).
						FROM(
							r.LEFT_JOIN(solved, pg.RawBool("TRUE")).
								LEFT_JOIN(materialRead, pg.RawBool("TRUE")).
								LEFT_JOIN(recent2, pg.RawBool("TRUE")),
						).
						ORDER_BY(
							pg.StringColumn("topic_id").From(r).ASC(),
							pg.StringColumn("origin").From(r).ASC(),
							pg.StringColumn("resource_id").From(r).ASC(),
						),
				),
				"origins",
				"selected",
			)
			rows, err := db.QueryRows(ctx, tx, stmt2)
			if err != nil {
				return err
			}
			result, err = pgx.CollectRows(rows, scanStudyCandidate)
			if err != nil {
				return err
			}
			pinned, err := readPinnedChecks(ctx, tx, actor, goal, topics, now)
			if err != nil {
				return err
			}
			pinnedByID := make(map[string]bool, len(pinned))
			for _, check := range pinned {
				pinnedByID[check.key.ID] = true
			}
			result = slices.DeleteFunc(result, func(row studyCandidate) bool {
				return row.origin == Tasks && pinnedByID[row.key.ID]
			})
			result = append(result, pinned...)

			return nil
		})

	return result, err
}

func scanStudyCandidate(row pgx.CollectableRow) (studyCandidate, error) {
	var c studyCandidate
	if err := row.Scan(&c.origin, &c.TopicID, &c.key.ID, &c.key.RevisionID, &c.Minutes,
		&c.Difficulty, &c.Languages, &c.AlreadySolved, &c.Recent); err != nil {
		return c, err
	}
	kind := ranking.Theory
	if c.origin == Tasks {
		kind = ranking.Practice
	}
	c.ResourceKey = ranking.ResourceKey{
		Kind:       kind,
		ID:         c.key.ID,
		RevisionID: c.key.RevisionID,
	}

	return c, nil
}

func readPinnedChecks(ctx context.Context, tx pgx.Tx, actor, goal string, topics []string, now time.Time) ([]studyCandidate, error) {
	learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
	retentionChecks := table.RetentionChecks.FromSchema("").AS("p")
	resourceProjectionCheckpoints := table.ResourceProjectionCheckpoints.FromSchema("").AS("c")
	item := table.ResourceProjectionItems.FromSchema("").AS("item")
	resourceProjectionTopics := table.ResourceProjectionTopics.FromSchema("").AS("t")
	r := pg.LATERAL(
		pg.SELECT(item.RevisionID.AS("revision_id"), item.Metadata.AS("metadata")).
			FROM(
				item.INNER_JOIN(
					resourceProjectionTopics,
					pg.AND(
						resourceProjectionTopics.Origin.EQ(item.Origin),
						resourceProjectionTopics.Generation.EQ(item.Generation),
						resourceProjectionTopics.ResourceID.EQ(item.ResourceID),
						resourceProjectionTopics.TopicID.EQ(retentionChecks.TopicID),
					),
				),
			).
			WHERE(
				pg.AND(
					item.Origin.EQ(pg.RawString("'tasks'")),
					item.Generation.EQ(resourceProjectionCheckpoints.ActiveGeneration),
					item.ResourceID.EQ(retentionChecks.TaskID),
					item.RevisionID.EQ(retentionChecks.TaskVersionID),
				),
			).
			LIMIT(1),
	).
		AS("r")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("").AS("o")
	first := pg.LATERAL(
		pg.SELECT(
			learningTaskOutcomes.GradedAt.AS("graded_at"),
			learningTaskOutcomes.TaskVersionID.AS("task_version_id"),
			learningTaskOutcomes.TopicIds.AS("topic_ids"),
		).
			FROM(learningTaskOutcomes).
			WHERE(
				pg.AND(
					learningTaskOutcomes.LearnerID.EQ(learnerGoals.UserID),
					learningTaskOutcomes.TaskID.EQ(retentionChecks.TaskID),
					learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
					learningTaskOutcomes.GradedAt.LT_EQ(pg.TimestampzExp(db.Param(now))),
				),
			).
			ORDER_BY(learningTaskOutcomes.GradedAt.ASC(), learningTaskOutcomes.SubmissionID.ASC()).
			LIMIT(1),
	).
		AS("first")
	runtime := pg.LATERAL(
		pg.SELECT(
			pg.Func(
				"jsonb_array_elements",
				pg.CASE().
					WHEN(
						pg.StringExp(
							pg.Func(
								"jsonb_typeof",
								pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Runtimes'"), "->"),
							),
						).
							EQ(pg.RawString("'array'")),
					).
					THEN(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Runtimes'"), "->")).
					ELSE(pg.StringExp(pg.CAST(pg.RawString("'[]'")).AS("jsonb"))),
			).
				AS("value"),
		),
	).
		AS("runtime")
	stmt := pg.SELECT(
		pg.CAST(retentionChecks.TopicID).AS_TEXT(),
		pg.CAST(retentionChecks.TaskID).AS_TEXT(),
		pg.CAST(retentionChecks.TaskVersionID).AS_TEXT(),
		retentionChecks.EstimatedMinutes,
		retentionChecks.ExpiresAt,
		pg.StringColumn("revision_id").From(r).IS_NOT_NULL(),
		pg.COALESCE(
			pg.StringExp(pg.BinaryOperator(pg.StringColumn("metadata").From(r), pg.RawString("'Difficulty'"), "->>")),
			pg.RawString("''"),
		),
		pg.CustomExpression(
			pg.Token("ARRAY"),
			pg.SELECT(pg.StringExp(pg.BinaryOperator(pg.StringColumn("value").From(runtime), pg.RawString("'ID'"), "->>"))).
				FROM(runtime),
		),
	).
		FROM(
			learnerGoals.INNER_JOIN(
				retentionChecks,
				retentionChecks.GoalID.EQ(learnerGoals.ID).AND(retentionChecks.GoalVersion.EQ(learnerGoals.Version)),
			).
				INNER_JOIN(resourceProjectionCheckpoints, resourceProjectionCheckpoints.Origin.EQ(pg.RawString("'tasks'"))).
				LEFT_JOIN(r, pg.RawBool("TRUE")).
				LEFT_JOIN(
					first,
					pg.AND(
						pg.StringColumn("task_version_id").From(first).EQ(retentionChecks.TaskVersionID),
						retentionChecks.TopicID.EQ(pg.ANY(pg.StringArrayColumn("topic_ids").From(first))),
						pg.TimestampzColumn("graded_at").From(first).GT_EQ(retentionChecks.AssignedAt),
						pg.TimestampzColumn("graded_at").From(first).LT(retentionChecks.ExpiresAt),
					),
				),
		).
		WHERE(
			pg.AND(
				learnerGoals.ID.EQ(pg.StringExp(db.Param(goal))),
				learnerGoals.UserID.EQ(pg.StringExp(db.Param(actor))),
				learnerGoals.Active,
				retentionChecks.TopicID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(topics)).AS("uuid[]")))),
				retentionChecks.ExpiresAt.GT(pg.TimestampzExp(db.Param(now))),
				pg.TimestampzColumn("graded_at").From(first).IS_NULL(),
			),
		).
		ORDER_BY(retentionChecks.TopicID.ASC())
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (studyCandidate, error) {
		c := studyCandidate{
			origin: Tasks,
		}
		var projected bool
		if err := row.Scan(&c.TopicID, &c.key.ID, &c.key.RevisionID, &c.Minutes, &c.ReviewExpiresAt,
			&projected, &c.Difficulty, &c.Languages); err != nil {
			return c, err
		}
		c.ResourceKey = ranking.ResourceKey{
			Kind:       ranking.Practice,
			ID:         c.key.ID,
			RevisionID: c.key.RevisionID,
		}
		c.IndependentCheck, c.DueReview = true, true
		if !projected {
			c.Minutes = 0
		}

		return c, nil
	})
}
