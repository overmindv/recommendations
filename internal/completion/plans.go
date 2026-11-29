package completion

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/mastery"
	"github.com/overmindv/recommendations/internal/ranking"
)

const maxVerificationPlans = 64

type basis struct {
	goalVersion int64
	planVersion int64
	topics      []string
}

type reviewPlan struct {
	basis
	goal     string
	current  bool
	checksOK bool
	allMet   bool
	guards   []string
	rank     ranking.Policy
	evidence mastery.Policy
}

func loadPlans(ctx context.Context, tx pgx.Tx, learner string, now time.Time) ([]reviewPlan, error) {
	learnerGoals := table.LearnerGoals.FromSchema("")
	goals := pg.CTE("goals").
		AS(
			pg.SELECT(learnerGoals.ID.AS("id"), learnerGoals.TargetTopics.AS("target_topics")).
				FROM(learnerGoals).
				WHERE(learnerGoals.UserID.EQ(pg.StringExp(db.Param(learner))).AND(learnerGoals.Active)),
		)
	g := goals.ALIAS("g")
	studyPlanHeads := table.StudyPlanHeads.FromSchema("").AS("h")
	g2 := goals.ALIAS("g")
	goalCompletionState := table.GoalCompletionState.FromSchema("").AS("s")
	wanted := pg.CTE("wanted").
		AS(
			pg.UNION(
				pg.SELECT(
					pg.StringColumn("id").From(g).AS("id"),
					pg.StringArrayColumn("target_topics").From(g).AS("target_topics"),
					studyPlanHeads.Version.AS("version"),
				).
					FROM(g.INNER_JOIN(studyPlanHeads, studyPlanHeads.GoalID.EQ(pg.StringColumn("id").From(g)))),
				pg.SELECT(
					pg.StringColumn("id").From(g2).AS("id"),
					pg.StringArrayColumn("target_topics").From(g2).AS("target_topics"),
					goalCompletionState.PlanVersion.AS("plan_version"),
				).
					FROM(
						g2.INNER_JOIN(
							goalCompletionState,
							pg.AND(
								goalCompletionState.GoalID.EQ(pg.StringColumn("id").From(g2)),
								goalCompletionState.LearnerID.EQ(pg.StringExp(db.Param(learner))),
								goalCompletionState.Verified,
							),
						),
					),
			),
		)
	w := wanted.ALIAS("w")
	studyPlanVersions := table.StudyPlanVersions.FromSchema("").AS("v")
	studyPlanHeads2 := table.StudyPlanHeads.FromSchema("").AS("h")
	outcome := pg.LATERAL(
		pg.SELECT(
			pg.Func(
				"jsonb_array_elements",
				pg.CASE().
					WHEN(
						pg.StringExp(
							pg.Func(
								"jsonb_typeof",
								pg.BinaryOperator(studyPlanVersions.Calendar, pg.RawString("'unmet_outcomes'"), "->"),
							),
						).
							EQ(pg.RawString("'array'")),
					).
					THEN(pg.BinaryOperator(studyPlanVersions.Calendar, pg.RawString("'unmet_outcomes'"), "->")).
					ELSE(pg.StringExp(pg.CAST(pg.RawString("'[]'")).AS("jsonb"))),
			).
				AS("value"),
		),
	).
		AS("outcome")
	studyPlanItems := table.StudyPlanItems.FromSchema("").AS("i")
	t := pg.LATERAL(pg.SELECT(pg.Func("unnest", studyPlanItems.RequiresChecks).AS("id"))).AS("t")
	studyPlanItems2 := table.StudyPlanItems.FromSchema("").AS("i")
	learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("").AS("o")
	stmt := db.Materialized(
		pg.WITH(goals, wanted)(
			pg.SELECT(
				pg.CAST(studyPlanVersions.GoalID).AS_TEXT(),
				studyPlanVersions.GoalVersion,
				studyPlanVersions.Version,
				studyPlanVersions.TargetTopics,
				studyPlanVersions.Version.EQ(studyPlanHeads2.Version),
				studyPlanVersions.RankingPolicy,
				studyPlanVersions.EvidencePolicy,
				pg.NOT(
					pg.EXISTS(
						pg.SELECT(pg.RawInt("1")).
							FROM(outcome).
							WHERE(
								pg.StringExp(
									pg.BinaryOperator(pg.StringColumn("value").From(outcome), pg.RawString("'topic_id'"), "->>"),
								).
									EQ(pg.ANY(pg.CAST(studyPlanVersions.TargetTopics).AS_TEXT_ARRAY())),
							),
					),
				),
				pg.CustomExpression(
					pg.Token("ARRAY"),
					pg.SELECT(pg.CAST(pg.StringColumn("id").From(t)).AS_TEXT()).
						DISTINCT().
						FROM(studyPlanItems.CROSS_JOIN(t)).
						WHERE(
							pg.AND(
								studyPlanItems.GoalID.EQ(studyPlanVersions.GoalID),
								studyPlanItems.PlanVersion.EQ(studyPlanVersions.Version),
								pg.NOT(studyPlanItems.Superseded),
							),
						).
						ORDER_BY(pg.CAST(pg.StringColumn("id").From(t)).AS_TEXT().ASC()).
						LIMIT(65),
				),
				pg.NOT(
					pg.EXISTS(
						pg.SELECT(pg.RawInt("1")).
							FROM(studyPlanItems2).
							WHERE(
								pg.AND(
									studyPlanItems2.GoalID.EQ(studyPlanVersions.GoalID),
									studyPlanItems2.PlanVersion.EQ(studyPlanVersions.Version),
									studyPlanItems2.Stage.EQ(pg.RawString("'independent_check'")),
									pg.NOT(studyPlanItems2.Superseded),
									pg.NOT(
										pg.BoolExp(
											pg.COALESCE(
												pg.WRAP(
													pg.SELECT(
														pg.AND(
															learningTaskOutcomes.Verdict.EQ(pg.RawString("'accepted'")),
															learningTaskOutcomes.TaskVersionID.EQ(studyPlanItems2.ResourceVersionID),
															studyPlanItems2.TopicID.EQ(pg.ANY(learningTaskOutcomes.TopicIds)),
															learningTaskOutcomes.GradedAt.GT_EQ(pg.TimestampzExp(pg.COALESCE(
																studyPlanItems2.EvidenceSince,
																studyPlanVersions.CreatedAt,
															))),
														),
													).
														FROM(learningTaskOutcomes).
														WHERE(
															pg.AND(
																learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(learner))),
																learningTaskOutcomes.TaskID.EQ(studyPlanItems2.ResourceID),
																learningTaskOutcomes.EvidenceKind.EQ(pg.RawString("'independent'")),
																learningTaskOutcomes.GradedAt.LT_EQ(pg.TimestampzExp(db.Param(now))),
															),
														).
														ORDER_BY(learningTaskOutcomes.GradedAt.ASC(), learningTaskOutcomes.SubmissionID.ASC()).
														LIMIT(1),
												),
												pg.RawBool("FALSE"),
											),
										),
									),
								),
							),
					),
				),
			).
				FROM(
					w.INNER_JOIN(
						studyPlanVersions,
						pg.AND(
							studyPlanVersions.GoalID.EQ(pg.StringColumn("id").From(w)),
							studyPlanVersions.Version.EQ(pg.IntegerColumn("version").From(w)),
						),
					).
						INNER_JOIN(studyPlanHeads2, studyPlanHeads2.GoalID.EQ(studyPlanVersions.GoalID)),
				).
				WHERE(
					pg.AND(
						studyPlanVersions.TargetTopics.CONTAINS(pg.StringArrayColumn("target_topics").From(w)),
						studyPlanVersions.TargetTopics.IS_CONTAINED_BY(pg.StringArrayColumn("target_topics").From(w)),
					),
				).
				ORDER_BY(studyPlanVersions.GoalID.ASC(), studyPlanVersions.Version.ASC()).
				LIMIT(65),
		),
		"goals",
	)
	rows, err := db.QueryRows(ctx, tx, stmt)
	if err != nil {
		return nil, err
	}
	plans, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (reviewPlan, error) {
		var plan reviewPlan
		var rank, evidence []byte
		if scanErr := row.Scan(&plan.goal, &plan.goalVersion, &plan.planVersion, &plan.topics, &plan.current,
			&rank, &evidence, &plan.allMet, &plan.guards, &plan.checksOK); scanErr != nil {
			return reviewPlan{}, scanErr
		}
		if decodeErr := json.Unmarshal(rank, &plan.rank); decodeErr != nil {
			return reviewPlan{}, decodeErr
		}
		if decodeErr := json.Unmarshal(evidence, &plan.evidence); decodeErr != nil {
			return reviewPlan{}, decodeErr
		}
		slices.Sort(plan.topics)

		return plan, nil
	})
	if len(plans) > maxVerificationPlans {
		return nil, errors.New("too many plans to verify for a learner")
	}

	return plans, err
}

func (p reviewPlan) requiredScores() map[string]int {
	if !p.allMet || !p.checksOK || !p.rank.Valid() || !p.evidence.Valid() ||
		len(p.topics) == 0 || len(p.guards) > ranking.MaxTopics {
		return nil
	}
	required := make(map[string]int, len(p.topics)+len(p.guards))
	for _, id := range p.topics {
		required[id] = p.rank.TargetBPS
	}
	for _, id := range p.guards {
		required[id] = max(required[id], p.rank.PrerequisiteMinBPS)
	}
	if len(required) > ranking.MaxTopics {
		return nil
	}

	return required
}

func (p reviewPlan) verified(evidence mastery.VerificationEvidence, required map[string]int) bool {
	topics := slices.Sorted(maps.Keys(required))
	for _, score := range evidence.Scores(p.evidence, topics) {
		if score.Uncertainty != "sufficient_for_policy" || score.ScoreBPS == nil || *score.ScoreBPS < required[score.ID] {
			return false
		}
	}

	return len(topics) != 0
}
