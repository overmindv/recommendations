package replay

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/consumer"
)

type Store struct {
	pool   *pgxpool.Pool
	source Source
}

const stateBuilding = "building"

func NewStore(pool *pgxpool.Pool, source Source) *Store {
	return &Store{
		pool:   pool,
		source: source,
	}
}

type Status struct {
	ID       string    `json:"id"`
	State    string    `json:"state"`
	Through  int64     `json:"through"`
	Manifest *Manifest `json:"manifest,omitempty"`
}

func (s *Store) Status(ctx context.Context, id string) (Status, error) {
	result := Status{
		ID: id,
	}
	var raw []byte
	evidenceReplayVersions := table.EvidenceReplayVersions.FromSchema("")
	stmt := pg.SELECT(evidenceReplayVersions.State, evidenceReplayVersions.Through, evidenceReplayVersions.Manifest).
		FROM(evidenceReplayVersions).
		WHERE(evidenceReplayVersions.ID.EQ(pg.StringExp(db.Param(id))))
	err := db.QueryRow(ctx, s.pool, stmt).Scan(&result.State, &result.Through, &raw)
	if err == nil && raw != nil {
		err = json.Unmarshal(raw, &result.Manifest)
	}

	return result, err
}
func (s *Store) Start(ctx context.Context) (string, error) {
	id := uuid.NewString()
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var available bool
		var revision int64
		evidenceReplayClock := table.EvidenceReplayClock.FromSchema("")
		stmt := pg.SELECT(evidenceReplayClock.BuildingVersion.IS_NULL(), evidenceReplayClock.LiveRevision).
			FROM(evidenceReplayClock).
			WHERE(evidenceReplayClock.Singleton).
			FOR(pg.UPDATE())
		if err := db.QueryRow(ctx, tx, stmt).Scan(&available, &revision); err != nil {
			return err
		}
		if !available {
			return ErrSnapshot
		}
		evidenceReplayVersions := table.EvidenceReplayVersions.FromSchema("")
		stmt2 := evidenceReplayVersions.INSERT(evidenceReplayVersions.ID, evidenceReplayVersions.State, evidenceReplayVersions.LiveRevision).
			VALUES(id, pg.RawString("'preparing'"), revision)
		if _, err := db.ExecStmt(ctx, tx, stmt2); err != nil {
			return err
		}
		evidenceReplayClock2 := table.EvidenceReplayClock.FromSchema("")
		stmt3 := evidenceReplayClock2.UPDATE(evidenceReplayClock2.BuildingVersion, evidenceReplayClock2.PausedUntil).
			SET(db.Param(id), pg.BinaryOperator(db.ClockTimestamp(), pg.INTERVAL(15, pg.MINUTE), "+")).
			WHERE(evidenceReplayClock2.Singleton)
		_, err := db.ExecStmt(ctx, tx, stmt3)

		return err
	})
	if err != nil {
		return "", err
	}

	return id, s.Prepare(ctx, id)
}
func (s *Store) Prepare(ctx context.Context, id string) error {
	manifest, err := s.source.Manifest(ctx, 0, 0)
	if err != nil {
		return err
	}
	if !manifest.Valid() {
		return ErrSnapshot
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockRun(ctx, tx, id); err != nil {
			return err
		}
		evidenceReplayVersions := table.EvidenceReplayVersions.FromSchema("")
		stmt := evidenceReplayVersions.UPDATE(evidenceReplayVersions.Manifest, evidenceReplayVersions.State).
			SET(db.Param(raw), pg.RawString("'building'")).
			WHERE(
				pg.AND(evidenceReplayVersions.ID.EQ(pg.StringExp(db.Param(id))), evidenceReplayVersions.State.EQ(pg.RawString("'preparing'"))),
			)
		tag, err := db.ExecStmt(ctx, tx, stmt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrSnapshot
		}

		return nil
	})
}
func lockRun(ctx context.Context, tx pgx.Tx, id string) error {
	var valid bool
	evidenceReplayClock := table.EvidenceReplayClock.FromSchema("").AS("c")
	evidenceReplayVersions := table.EvidenceReplayVersions.FromSchema("").AS("v")
	stmt := pg.SELECT(
		pg.AND(
			evidenceReplayClock.BuildingVersion.EQ(pg.StringExp(db.Param(id))),
			evidenceReplayClock.PausedUntil.GT(db.ClockTimestamp()),
			evidenceReplayClock.LiveRevision.EQ(evidenceReplayVersions.LiveRevision),
		),
	).
		FROM(evidenceReplayClock.INNER_JOIN(evidenceReplayVersions, evidenceReplayVersions.ID.EQ(pg.StringExp(db.Param(id))))).
		WHERE(evidenceReplayClock.Singleton).
		FOR(pg.UPDATE().OF(evidenceReplayClock, evidenceReplayVersions))
	err := db.QueryRow(ctx, tx, stmt).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrSnapshot
	}

	return nil
}
func (s *Store) Step(ctx context.Context, id string) error {
	status, err := s.Status(ctx, id)
	if err != nil {
		return err
	}
	if status.State == "preparing" {
		return s.Prepare(ctx, id)
	}
	if status.State != stateBuilding || status.Manifest == nil {
		return ErrSnapshot
	}
	if status.Through == status.Manifest.Watermark {
		return nil
	}
	page, err := s.source.Page(ctx, *status.Manifest, status.Through)
	if err != nil {
		return err
	}

	return s.ApplyPage(ctx, id, status.Through, *status.Manifest, page)
}
func (s *Store) ApplyPage(ctx context.Context, id string, after int64, m Manifest, page Page) error {
	if !m.Valid() || page.Watermark != m.Watermark || page.PrivacyEpoch != m.PrivacyEpoch || page.Events == nil || len(page.Events) > 100 || page.Through < after || page.Through > m.Watermark || (page.More && (len(page.Events) == 0 || page.Through <= after)) || (!page.More && page.Through != m.Watermark) {
		return ErrSnapshot
	}

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockRun(ctx, tx, id); err != nil {
			return err
		}
		var current int64
		var raw []byte
		var state string
		evidenceReplayVersions := table.EvidenceReplayVersions.FromSchema("")
		stmt := pg.SELECT(evidenceReplayVersions.Through, evidenceReplayVersions.Manifest, evidenceReplayVersions.State).
			FROM(evidenceReplayVersions).
			WHERE(evidenceReplayVersions.ID.EQ(pg.StringExp(db.Param(id))))
		if err := db.QueryRow(ctx, tx, stmt).Scan(&current, &raw, &state); err != nil {
			return err
		}
		var persisted Manifest
		if json.Unmarshal(raw, &persisted) != nil || !sameManifest(persisted, m) || current != after || state != stateBuilding {
			return ErrSnapshot
		}
		position := after
		for _, entry := range page.Events {
			if entry.Position <= position || entry.Position > page.Through {
				return ErrSnapshot
			}
			position = entry.Position
			digest, err := Digest(entry.Event)
			if err != nil {
				return err
			}
			expected, err := hex.DecodeString(entry.SHA256)
			if err != nil || !bytes.Equal(expected, digest) {
				return ErrSnapshot
			}
			eventID, outcome, err := consumer.DecodeReplayOutcome(entry.Event)
			if err != nil {
				return err
			}
			evidenceReplayEntries := table.EvidenceReplayEntries.FromSchema("")
			stmt2 := evidenceReplayEntries.INSERT(
				evidenceReplayEntries.VersionID,
				evidenceReplayEntries.Position,
				evidenceReplayEntries.EventID,
				evidenceReplayEntries.Digest,
			).
				VALUES(id, position, eventID, digest)
			if _, err = db.ExecStmt(ctx, tx, stmt2); err != nil {
				return err
			}
			if err = stageOutcome(ctx, tx, id, eventID, outcome); err != nil {
				return err
			}
		}
		if page.More && position != page.Through {
			return ErrSnapshot
		}
		var count int64
		evidenceReplayEntries2 := table.EvidenceReplayEntries.FromSchema("")
		stmt3 := pg.SELECT(pg.COUNT(pg.STAR)).FROM(evidenceReplayEntries2).WHERE(evidenceReplayEntries2.VersionID.EQ(pg.StringExp(db.Param(id))))
		if err := db.QueryRow(ctx, tx, stmt3).Scan(&count); err != nil {
			return err
		}
		if count > m.Count {
			return ErrSnapshot
		}
		evidenceReplayVersions2 := table.EvidenceReplayVersions.FromSchema("")
		stmt4 := evidenceReplayVersions2.UPDATE(evidenceReplayVersions2.Through).
			SET(db.Param(page.Through)).
			WHERE(evidenceReplayVersions2.ID.EQ(pg.StringExp(db.Param(id))))
		if _, err := db.ExecStmt(ctx, tx, stmt4); err != nil {
			return err
		}
		evidenceReplayClock := table.EvidenceReplayClock.FromSchema("")
		stmt5 := evidenceReplayClock.UPDATE(evidenceReplayClock.PausedUntil).
			SET(pg.BinaryOperator(db.ClockTimestamp(), pg.INTERVAL(15, pg.MINUTE), "+")).
			WHERE(evidenceReplayClock.Singleton)
		_, err := db.ExecStmt(ctx, tx, stmt5)

		return err
	})
}

func stageOutcome(ctx context.Context, tx pgx.Tx, version, eventID string, o consumer.ReplayOutcome) error {
	if len(o.Topics) > 1 {
		var known bool
		learningTaskOutcomes := table.LearningTaskOutcomes.FromSchema("")
		stmt := pg.SELECT(
			pg.EXISTS(
				pg.SELECT(pg.RawInt("1")).
					FROM(learningTaskOutcomes).
					WHERE(
						pg.AND(
							learningTaskOutcomes.SubmissionID.EQ(pg.StringExp(db.Param(o.SubmissionID))),
							learningTaskOutcomes.LearnerID.EQ(pg.StringExp(db.Param(o.LearnerID))),
							learningTaskOutcomes.TaskID.EQ(pg.StringExp(db.Param(o.TaskID))),
							learningTaskOutcomes.TaskVersionID.EQ(pg.StringExp(db.Param(o.VersionID))),
							pg.BoolExp(pg.BinaryOperator(learningTaskOutcomes.TopicIds, db.Param(o.Topics), "=")),
						),
					),
			),
		)
		if err := db.QueryRow(ctx, tx, stmt).Scan(&known); err != nil {
			return err
		}
		if !known {
			return ErrSnapshot
		}
	}
	kind := "non_independent"
	if *o.Independent {
		kind = "independent"
	}
	// Если прежняя попытка есть, сохраняем её зафиксированные веса, включая unknown(NULL).
	evidenceReplayOutcomes := table.EvidenceReplayOutcomes.FromSchema("").AS("o")
	learningTaskOutcomes2 := table.LearningTaskOutcomes.FromSchema("")
	stmt2 := evidenceReplayOutcomes.INSERT(
		evidenceReplayOutcomes.VersionID,
		evidenceReplayOutcomes.EventID,
		evidenceReplayOutcomes.SubmissionID,
		evidenceReplayOutcomes.LearnerID,
		evidenceReplayOutcomes.TaskID,
		evidenceReplayOutcomes.TaskVersionID,
		evidenceReplayOutcomes.TopicIds,
		evidenceReplayOutcomes.Verdict,
		evidenceReplayOutcomes.EvidenceKind,
		evidenceReplayOutcomes.GradedAt,
		evidenceReplayOutcomes.CorrectionVersion,
		evidenceReplayOutcomes.TopicWeights,
	).
		VALUES(
			version,
			eventID,
			o.SubmissionID,
			o.LearnerID,
			o.TaskID,
			o.VersionID,
			o.Topics,
			o.Verdict,
			kind,
			o.GradedAt,
			o.Correction,
			pg.WRAP(
				pg.SELECT(learningTaskOutcomes2.TopicWeights).
					FROM(learningTaskOutcomes2).
					WHERE(learningTaskOutcomes2.SubmissionID.EQ(pg.StringExp(db.Param(o.SubmissionID)))),
			),
		).
		ON_CONFLICT(evidenceReplayOutcomes.VersionID, evidenceReplayOutcomes.SubmissionID).
		DO_UPDATE(
			pg.SET(
				evidenceReplayOutcomes.EventID.SET(evidenceReplayOutcomes.EXCLUDED.EventID),
				evidenceReplayOutcomes.Verdict.SET(evidenceReplayOutcomes.EXCLUDED.Verdict),
				evidenceReplayOutcomes.EvidenceKind.SET(evidenceReplayOutcomes.EXCLUDED.EvidenceKind),
				evidenceReplayOutcomes.GradedAt.SET(evidenceReplayOutcomes.EXCLUDED.GradedAt),
				evidenceReplayOutcomes.CorrectionVersion.SET(evidenceReplayOutcomes.EXCLUDED.CorrectionVersion),
			).
				WHERE(
					pg.AND(
						evidenceReplayOutcomes.CorrectionVersion.LT(evidenceReplayOutcomes.EXCLUDED.CorrectionVersion),
						pg.ROW(
							evidenceReplayOutcomes.LearnerID,
							evidenceReplayOutcomes.TaskID,
							evidenceReplayOutcomes.TaskVersionID,
							evidenceReplayOutcomes.TopicIds,
						).
							EQ(
								pg.ROW(
									evidenceReplayOutcomes.EXCLUDED.LearnerID,
									evidenceReplayOutcomes.EXCLUDED.TaskID,
									evidenceReplayOutcomes.EXCLUDED.TaskVersionID,
									evidenceReplayOutcomes.EXCLUDED.TopicIds,
								),
							),
					),
				),
		)
	_, err := db.ExecStmt(ctx, tx, stmt2)
	if err != nil {
		return err
	}
	var consistent bool
	evidenceReplayOutcomes2 := table.EvidenceReplayOutcomes.FromSchema("")
	stmt3 := pg.SELECT(
		pg.AND(
			pg.ROW(
				evidenceReplayOutcomes2.LearnerID,
				evidenceReplayOutcomes2.TaskID,
				evidenceReplayOutcomes2.TaskVersionID,
				evidenceReplayOutcomes2.TopicIds,
			).
				EQ(
					pg.ROW(
						pg.CAST(db.Param(o.LearnerID)).AS_UUID(),
						pg.CAST(db.Param(o.TaskID)).AS_UUID(),
						pg.CAST(db.Param(o.VersionID)).AS_UUID(),
						pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(o.Topics)).AS("uuid[]")),
					),
				),
			pg.OR(
				evidenceReplayOutcomes2.CorrectionVersion.GT(pg.IntExp(db.Param(o.Correction))),
				pg.AND(
					evidenceReplayOutcomes2.CorrectionVersion.EQ(pg.IntExp(db.Param(o.Correction))),
					pg.ROW(evidenceReplayOutcomes2.Verdict, evidenceReplayOutcomes2.EvidenceKind, evidenceReplayOutcomes2.GradedAt).
						EQ(pg.ROW(db.Param(o.Verdict), db.Param(kind), db.Param(o.GradedAt))),
				),
			),
		),
	).
		FROM(evidenceReplayOutcomes2).
		WHERE(
			pg.AND(
				evidenceReplayOutcomes2.VersionID.EQ(pg.StringExp(db.Param(version))),
				evidenceReplayOutcomes2.SubmissionID.EQ(pg.StringExp(db.Param(o.SubmissionID))),
			),
		)
	if err = db.QueryRow(ctx, tx, stmt3).Scan(&consistent); err != nil {
		return err
	}
	if !consistent {
		return ErrSnapshot
	}
	// Сохраняем также более старую коррекцию, пришедшую после новой; она не меняет attempt.
	evidenceReplayHistory := table.EvidenceReplayHistory.FromSchema("")
	learningTaskOutcomes3 := table.LearningTaskOutcomes.FromSchema("")
	stmt4 := evidenceReplayHistory.INSERT(
		evidenceReplayHistory.VersionID,
		evidenceReplayHistory.EventID,
		evidenceReplayHistory.SubmissionID,
		evidenceReplayHistory.LearnerID,
		evidenceReplayHistory.CorrectionVersion,
		evidenceReplayHistory.Proof,
	).
		VALUES(
			version,
			eventID,
			o.SubmissionID,
			o.LearnerID,
			o.Correction,
			pg.Func(
				"jsonb_build_object",
				pg.RawString("'event_id'"),
				pg.CAST(db.Param(eventID)).AS_UUID(),
				pg.RawString("'submission_id'"),
				pg.CAST(db.Param(o.SubmissionID)).AS_UUID(),
				pg.RawString("'learner_id'"),
				pg.CAST(db.Param(o.LearnerID)).AS_UUID(),
				pg.RawString("'correction_version'"),
				pg.CAST(db.Param(o.Correction)).AS_BIGINT(),
				pg.RawString("'task_id'"),
				pg.CAST(db.Param(o.TaskID)).AS_UUID(),
				pg.RawString("'task_version_id'"),
				pg.CAST(db.Param(o.VersionID)).AS_UUID(),
				pg.RawString("'topic_ids'"),
				pg.ArrayExp[pg.StringExpression](pg.CAST(db.Param(o.Topics)).AS("uuid[]")),
				pg.RawString("'verdict'"),
				pg.CAST(db.Param(o.Verdict)).AS_TEXT(),
				pg.RawString("'evidence_kind'"),
				pg.CAST(db.Param(kind)).AS_TEXT(),
				pg.RawString("'graded_at'"),
				pg.CAST(db.Param(o.GradedAt)).AS_TIMESTAMPZ(),
				pg.RawString("'topic_weights'"),
				pg.WRAP(
					pg.SELECT(learningTaskOutcomes3.TopicWeights).
						FROM(learningTaskOutcomes3).
						WHERE(learningTaskOutcomes3.SubmissionID.EQ(pg.StringExp(db.Param(o.SubmissionID)))),
				),
			),
		)
	_, err = db.ExecStmt(ctx, tx, stmt4)

	return err
}

func (s *Store) Cancel(ctx context.Context, id string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var current *string
		evidenceReplayClock := table.EvidenceReplayClock.FromSchema("")
		stmt := pg.SELECT(pg.CAST(evidenceReplayClock.BuildingVersion).AS_TEXT()).
			FROM(evidenceReplayClock).
			WHERE(evidenceReplayClock.Singleton).
			FOR(pg.UPDATE())
		if err := db.QueryRow(ctx, tx, stmt).Scan(&current); err != nil {
			return err
		}
		if current == nil || *current != id {
			return ErrSnapshot
		}
		entries := table.EvidenceReplayEntries.FromSchema("")
		outcomes := table.EvidenceReplayOutcomes.FromSchema("")
		history := table.EvidenceReplayHistory.FromSchema("")
		versions := table.EvidenceReplayVersions.FromSchema("")
		versionID := pg.StringExp(db.Param(id))
		for _, cancel := range []pg.Statement{
			entries.DELETE().WHERE(entries.VersionID.EQ(versionID)),
			outcomes.DELETE().WHERE(outcomes.VersionID.EQ(versionID)),
			history.DELETE().WHERE(history.VersionID.EQ(versionID)),
			versions.UPDATE(versions.State).SET(pg.RawString("'cancelled'")).WHERE(versions.ID.EQ(versionID)),
			evidenceReplayClock.UPDATE(evidenceReplayClock.BuildingVersion, evidenceReplayClock.PausedUntil).
				SET(pg.NULL, pg.NULL).
				WHERE(evidenceReplayClock.Singleton.AND(evidenceReplayClock.BuildingVersion.EQ(versionID))),
		} {
			if _, err := db.ExecStmt(ctx, tx, cancel); err != nil {
				return err
			}
		}

		return nil
	})
}
