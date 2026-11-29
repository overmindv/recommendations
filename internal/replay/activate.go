package replay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	completionqueue "github.com/overmindv/recommendations/internal/completion/queue"
	"github.com/overmindv/recommendations/internal/mastery"
)

func sameManifest(a, b Manifest) bool {
	return a.Watermark == b.Watermark && a.PrivacyEpoch == b.PrivacyEpoch && a.Count == b.Count && a.SHA256 == b.SHA256 && a.LegacyMissing == b.LegacyMissing && a.CompleteSince.Equal(b.CompleteSince)
}

type ActivationOptions struct {
	Mastery          *mastery.Policy
	CompletionChecks bool
}

func (s *Store) Activate(ctx context.Context, id string, options ActivationOptions) error {
	status, err := s.Status(ctx, id)
	if err != nil {
		return err
	}
	if status.State == "active" {
		return nil
	}
	if status.State != stateBuilding || status.Manifest == nil || status.Through != status.Manifest.Watermark {
		return ErrSnapshot
	}
	expected := *status.Manifest
	current, err := s.source.Manifest(ctx, expected.Watermark, expected.PrivacyEpoch)
	if err != nil {
		return err
	}
	if !sameManifest(expected, current) {
		return ErrSnapshot
	}
	var baselines *mastery.Postgres
	if options.Mastery != nil {
		baselines, err = mastery.NewPostgres(ctx, s.pool, *options.Mastery)
		if err != nil {
			return err
		}
	}

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockRun(ctx, tx, id); err != nil {
			return err
		}
		evidenceReplayEntries := table.EvidenceReplayEntries.FromSchema("")
		stmt := pg.SELECT(evidenceReplayEntries.Digest).
			FROM(evidenceReplayEntries).
			WHERE(evidenceReplayEntries.VersionID.EQ(pg.StringExp(db.Param(id)))).
			ORDER_BY(evidenceReplayEntries.Position.ASC())
		rows, err := db.QueryRows(ctx, tx, stmt)
		if err != nil {
			return err
		}
		hash := sha256.New()
		var count int64
		for rows.Next() {
			var digest []byte
			if err = rows.Scan(&digest); err != nil {
				rows.Close()

				return err
			}
			_, _ = hash.Write(digest)
			count++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if count != expected.Count || hex.EncodeToString(hash.Sum(nil)) != expected.SHA256 {
			return ErrSnapshot
		}
		// Ограничиваем атомарную замену и пересчёт заранее; переполнение не даёт partial switch.
		var oldCount int64
		learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
		stmt2 := pg.SELECT(pg.COUNT(pg.STAR)).FROM(learningTaskOutcomes)
		if err = db.QueryRow(ctx, tx, stmt2).Scan(&oldCount); err != nil {
			return err
		}
		if oldCount > MaxEvents {
			return ErrSnapshot
		}
		learnerGoals := table.LearnerGoals.FromSchema("").AS("g")
		learningTaskOutcomes2 := table.LearningTaskOutcomes.FromSchema("").AS("o")
		evidenceReplayOutcomes := table.EvidenceReplayOutcomes.FromSchema("").AS("o")
		stmt3 := pg.SELECT(pg.CAST(learnerGoals.ID).AS_TEXT()).
			FROM(learnerGoals).
			WHERE(
				pg.AND(
					learnerGoals.Active,
					pg.OR(
						pg.EXISTS(
							pg.SELECT(pg.RawInt("1")).FROM(learningTaskOutcomes2).WHERE(learningTaskOutcomes2.LearnerID.EQ(learnerGoals.UserID)),
						),
						pg.EXISTS(
							pg.SELECT(pg.RawInt("1")).
								FROM(evidenceReplayOutcomes).
								WHERE(
									pg.AND(
										evidenceReplayOutcomes.VersionID.EQ(pg.StringExp(db.Param(id))),
										evidenceReplayOutcomes.LearnerID.EQ(learnerGoals.UserID),
									),
								),
						),
					),
				),
			).
			ORDER_BY(learnerGoals.UserID.ASC(), learnerGoals.ID.ASC()).
			LIMIT(1025).
			FOR(pg.UPDATE())
		rows, err = db.QueryRows(ctx, tx, stmt3)
		if err != nil {
			return err
		}
		goals, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if len(goals) > 1024 {
			return ErrSnapshot
		}
		var hasBaselines bool
		masteryBaselines := table.MasteryBaselines.FromSchema("")
		stmt4 := pg.SELECT(
			pg.EXISTS(
				pg.SELECT(pg.RawInt("1")).
					FROM(masteryBaselines).
					WHERE(masteryBaselines.GoalID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(goals)).AS("uuid[]"))))),
			),
		)
		if err = db.QueryRow(ctx, tx, stmt4).Scan(&hasBaselines); err != nil {
			return err
		}
		if hasBaselines && baselines == nil {
			return ErrSnapshot
		}
		learningTaskOutcomes3 := table.LearningTaskOutcomes.FromSchema("")
		stmt5 := learningTaskOutcomes3.DELETE().WHERE(pg.Bool(true))
		if _, err = db.ExecStmt(ctx, tx, stmt5); err != nil {
			return err
		}
		learningTaskOutcomes4 := table.LearningTaskOutcomes.FromSchema("")
		evidenceReplayOutcomes2 := table.EvidenceReplayOutcomes.FromSchema("")
		stmt6 := learningTaskOutcomes4.INSERT(
			learningTaskOutcomes4.SubmissionID,
			learningTaskOutcomes4.LearnerID,
			learningTaskOutcomes4.TaskID,
			learningTaskOutcomes4.TaskVersionID,
			learningTaskOutcomes4.TopicIds,
			learningTaskOutcomes4.Verdict,
			learningTaskOutcomes4.EvidenceKind,
			learningTaskOutcomes4.GradedAt,
			learningTaskOutcomes4.EventID,
			learningTaskOutcomes4.CorrectionVersion,
			learningTaskOutcomes4.TopicWeights,
		).
			QUERY(
				pg.SELECT(
					evidenceReplayOutcomes2.SubmissionID,
					evidenceReplayOutcomes2.LearnerID,
					evidenceReplayOutcomes2.TaskID,
					evidenceReplayOutcomes2.TaskVersionID,
					evidenceReplayOutcomes2.TopicIds,
					evidenceReplayOutcomes2.Verdict,
					evidenceReplayOutcomes2.EvidenceKind,
					evidenceReplayOutcomes2.GradedAt,
					evidenceReplayOutcomes2.EventID,
					evidenceReplayOutcomes2.CorrectionVersion,
					evidenceReplayOutcomes2.TopicWeights,
				).
					FROM(evidenceReplayOutcomes2).
					WHERE(evidenceReplayOutcomes2.VersionID.EQ(pg.StringExp(db.Param(id)))),
			)
		if _, err = db.ExecStmt(ctx, tx, stmt6); err != nil {
			return err
		}
		learningOutcomeHistory := table.LearningOutcomeHistory.FromSchema("")
		evidenceReplayHistory := table.EvidenceReplayHistory.FromSchema("")
		stmt7 := learningOutcomeHistory.INSERT(
			learningOutcomeHistory.EventID,
			learningOutcomeHistory.SubmissionID,
			learningOutcomeHistory.LearnerID,
			learningOutcomeHistory.CorrectionVersion,
			learningOutcomeHistory.Proof,
		).
			QUERY(
				pg.SELECT(
					evidenceReplayHistory.EventID,
					evidenceReplayHistory.SubmissionID,
					evidenceReplayHistory.LearnerID,
					evidenceReplayHistory.CorrectionVersion,
					evidenceReplayHistory.Proof,
				).
					FROM(evidenceReplayHistory).
					WHERE(evidenceReplayHistory.VersionID.EQ(pg.StringExp(db.Param(id)))),
			).
			ON_CONFLICT().
			DO_NOTHING()
		if _, err = db.ExecStmt(ctx, tx, stmt7); err != nil {
			return err
		}
		if baselines != nil && len(goals) > 0 {
			if _, err = baselines.RefreshObservedGoals(ctx, tx, goals); err != nil {
				return err
			}
		}
		studyPlanRebuilds := table.StudyPlanRebuilds.FromSchema("").AS("q")
		studyPlanHeads := table.StudyPlanHeads.FromSchema("").AS("h")
		studyPlanFeedbackState := table.StudyPlanFeedbackState.FromSchema("").AS("f")
		stmt8 := studyPlanRebuilds.INSERT(
			studyPlanRebuilds.GoalID,
			studyPlanRebuilds.FirstRequestedAt,
			studyPlanRebuilds.RequestedAt,
			studyPlanRebuilds.AvailableAt,
		).
			QUERY(
				pg.SELECT(studyPlanHeads.GoalID, db.StatementTimestamp(), db.StatementTimestamp(), db.StatementTimestamp()).
					FROM(studyPlanHeads.LEFT_JOIN(studyPlanFeedbackState, studyPlanFeedbackState.GoalID.EQ(studyPlanHeads.GoalID))).
					WHERE(
						pg.AND(
							studyPlanHeads.GoalID.EQ(pg.ANY(pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(goals)).AS("uuid[]")))),
							studyPlanFeedbackState.PausedAt.IS_NULL(),
						),
					).
					ORDER_BY(studyPlanHeads.GoalID.ASC()),
			).
			ON_CONFLICT(studyPlanRebuilds.GoalID).
			DO_UPDATE(
				pg.SET(
					studyPlanRebuilds.Revision.SET(studyPlanRebuilds.Revision.ADD(pg.RawInt("1"))),
					studyPlanRebuilds.RequestedAt.SET(studyPlanRebuilds.EXCLUDED.RequestedAt),
					studyPlanRebuilds.AvailableAt.SET(studyPlanRebuilds.EXCLUDED.AvailableAt),
				),
			)
		if _, err = db.ExecStmt(ctx, tx, stmt8); err != nil {
			return err
		}
		if err = completionqueue.RequestReplay(ctx, tx, goals, options.CompletionChecks); err != nil {
			return err
		}
		evidenceReplayVersions := table.EvidenceReplayVersions.FromSchema("")
		stmt9 := evidenceReplayVersions.UPDATE(evidenceReplayVersions.State).
			SET(pg.RawString("'superseded'")).
			WHERE(evidenceReplayVersions.State.EQ(pg.RawString("'active'")))
		if _, err = db.ExecStmt(ctx, tx, stmt9); err != nil {
			return err
		}
		evidenceReplayVersions2 := table.EvidenceReplayVersions.FromSchema("")
		stmt10 := evidenceReplayVersions2.UPDATE(evidenceReplayVersions2.State).
			SET(pg.RawString("'active'")).
			WHERE(evidenceReplayVersions2.ID.EQ(pg.StringExp(db.Param(id))))
		if _, err = db.ExecStmt(ctx, tx, stmt10); err != nil {
			return err
		}
		evidenceReplayClock := table.EvidenceReplayClock.FromSchema("")
		stmt11 := evidenceReplayClock.UPDATE(
			evidenceReplayClock.ActiveVersion,
			evidenceReplayClock.BuildingVersion,
			evidenceReplayClock.PausedUntil,
		).
			SET(db.Param(id), pg.NULL, pg.NULL).
			WHERE(evidenceReplayClock.Singleton)
		_, err = db.ExecStmt(ctx, tx, stmt11)

		return err
	})
}
