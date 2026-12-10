package studyactivity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/internal/projection/resources"
)

type Catalog interface {
	VerifyVersions(context.Context, resources.Origin, []resources.VersionKey) (map[resources.VersionKey]resources.Candidate, error)
}

type Postgres struct {
	pool    *pgxpool.Pool
	ttl     time.Duration
	catalog Catalog
}

func NewPostgres(pool *pgxpool.Pool, ttl time.Duration, catalog Catalog) (*Postgres, error) {
	if pool == nil || catalog == nil || ttl < time.Hour || ttl > 30*24*time.Hour {
		return nil, ErrInvalid
	}

	return &Postgres{
		pool:    pool,
		ttl:     ttl,
		catalog: catalog,
	}, nil
}

func (p *Postgres) Capture(ctx context.Context, actor string, in Input) (Receipt, error) {
	// Проверка до SQL защищает от невалидных UUID и лишних запросов каталога.
	if err := in.validateShape(actor); err != nil {
		return Receipt{}, err
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Receipt{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Один actor не может удвоить интервал через параллельные вкладки/реплики.
	stmt := pg.SELECT(pg.Func("pg_advisory_xact_lock", pg.Func("hashtextextended", db.Param(actor), pg.RawInt("205"))))
	if _, err = db.ExecStmt(ctx, tx, stmt); err != nil {
		return Receipt{}, err
	}
	var now time.Time
	stmt2 := pg.SELECT(db.ClockTimestamp())
	if err = db.QueryRow(ctx, tx, stmt2).Scan(&now); err != nil {
		return Receipt{}, err
	}
	// Нормализуем время до точности PostgreSQL, чтобы TTL и replay совпадали.
	in.OccurredAt = in.OccurredAt.UTC().Truncate(time.Microsecond)
	payload, err := json.Marshal(in)
	if err != nil {
		return Receipt{}, err
	}
	hash := sha256.Sum256(payload)
	result := Receipt{
		ClientEventID: in.ClientEventID,
		Trust:         Trust,
	}
	var oldHash []byte
	studyActivity := table.StudyActivity.FromSchema("")
	stmt3 := pg.SELECT(studyActivity.PayloadHash, studyActivity.AcceptedSeconds, studyActivity.ExpiresAt).
		FROM(studyActivity).
		WHERE(
			pg.AND(
				studyActivity.ActorID.EQ(pg.StringExp(db.Param(actor))),
				studyActivity.ClientEventID.EQ(pg.StringExp(db.Param(in.ClientEventID))),
			),
		)
	err = db.QueryRow(ctx, tx, stmt3).Scan(&oldHash, &result.AcceptedSeconds, &result.ExpiresAt)
	if err == nil {
		result.ExpiresAt = result.ExpiresAt.UTC()
		if !bytes.Equal(oldHash, hash[:]) {
			return Receipt{}, ErrConflict
		}
		if !result.ExpiresAt.After(now) {
			return Receipt{}, ErrInvalid
		}

		return result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Receipt{}, err
	}
	if err = in.Validate(actor, now, p.ttl); err != nil {
		return Receipt{}, err
	}
	window := now.UTC().Truncate(time.Hour)
	var lastReceived, lastWindow time.Time
	var count int
	studyActivityRate := table.StudyActivityRate.FromSchema("")
	stmt4 := pg.SELECT(studyActivityRate.ReceivedAt, studyActivityRate.WindowStart, studyActivityRate.EventCount).
		FROM(studyActivityRate).
		WHERE(studyActivityRate.ActorID.EQ(pg.StringExp(db.Param(actor))))
	err = db.QueryRow(ctx, tx, stmt4).Scan(&lastReceived, &lastWindow, &count)
	if err == nil {
		if now.Sub(lastReceived) < MinInterval || (lastWindow.Equal(window) && count >= MaxHourlyEvents) {
			return Receipt{}, ErrRate
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Receipt{}, err
	}
	var previous Input
	var previousRaw []byte
	var receivedBefore time.Time
	studyActivity2 := table.StudyActivity.FromSchema("")
	stmt5 := pg.SELECT(studyActivity2.Payload, studyActivity2.ReceivedAt).
		FROM(studyActivity2).
		WHERE(studyActivity2.ActorID.EQ(pg.StringExp(db.Param(actor)))).
		ORDER_BY(studyActivity2.ReceivedAt.DESC()).
		LIMIT(1)
	err = db.QueryRow(ctx, tx, stmt5).Scan(&previousRaw, &receivedBefore)
	if err == nil {
		if err = json.Unmarshal(previousRaw, &previous); err != nil {
			return Receipt{}, err
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Receipt{}, err
	}
	key := resources.VersionKey{
		ID:         in.ResourceID,
		RevisionID: in.ResourceRevisionID,
	}
	available, err := p.catalog.VerifyVersions(ctx, resources.Origin(in.ResourceKind), []resources.VersionKey{key})
	if err != nil {
		return Receipt{}, err
	}
	if _, ok := available[key]; !ok {
		return Receipt{}, ErrResource
	}
	result.AcceptedSeconds = AcceptedTime(previous, in, receivedBefore, now)
	// Та же граница, что у проверки возраста нового события: после очистки
	// future-skew событие нельзя вставить повторно до истечения client TTL.
	result.ExpiresAt = in.OccurredAt.Add(p.ttl).UTC().Truncate(time.Microsecond)
	studyActivity3 := table.StudyActivity.FromSchema("")
	stmt6 := studyActivity3.INSERT(
		studyActivity3.ActorID,
		studyActivity3.ClientEventID,
		studyActivity3.PayloadHash,
		studyActivity3.Payload,
		studyActivity3.AcceptedSeconds,
		studyActivity3.ReceivedAt,
		studyActivity3.ExpiresAt,
	).
		VALUES(actor, in.ClientEventID, hash[:], payload, result.AcceptedSeconds, now, result.ExpiresAt)
	_, err = db.ExecStmt(ctx, tx, stmt6)
	if err != nil {
		return Receipt{}, err
	}
	studyActivityRate2 := table.StudyActivityRate.FromSchema("")
	stmt7 := studyActivityRate2.INSERT(
		studyActivityRate2.ActorID,
		studyActivityRate2.ReceivedAt,
		studyActivityRate2.WindowStart,
		studyActivityRate2.EventCount,
		studyActivityRate2.ExpiresAt,
	).
		VALUES(actor, now, window, pg.RawInt("1"), now.Add(p.ttl)).
		ON_CONFLICT(studyActivityRate2.ActorID).
		DO_UPDATE(
			pg.SET(
				studyActivityRate2.ReceivedAt.SET(studyActivityRate2.EXCLUDED.ReceivedAt),
				studyActivityRate2.WindowStart.SET(studyActivityRate2.EXCLUDED.WindowStart),
				studyActivityRate2.EventCount.SET(
					pg.IntExp(
						pg.CASE().
							WHEN(studyActivityRate2.WindowStart.EQ(studyActivityRate2.EXCLUDED.WindowStart)).
							THEN(studyActivityRate2.EventCount.ADD(pg.RawInt("1"))).
							ELSE(pg.RawInt("1")),
					),
				),
				studyActivityRate2.ExpiresAt.SET(studyActivityRate2.EXCLUDED.ExpiresAt),
			),
		)
	_, err = db.ExecStmt(ctx, tx, stmt7)
	if err != nil {
		return Receipt{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return Receipt{}, err
	}

	return result, nil
}

// Prune удаляет только ограниченный пакет новой таблицы, без чужих evidence/планов.
func (p *Postgres) Prune(ctx context.Context) error {
	studyActivity := table.StudyActivity.FromSchema("")
	expired := pg.CTE("expired").
		AS(
			pg.SELECT(studyActivity.ActorID.AS("actor_id"), studyActivity.ClientEventID.AS("client_event_id")).
				FROM(studyActivity).
				WHERE(studyActivity.ExpiresAt.LT_EQ(db.ClockTimestamp())).
				ORDER_BY(studyActivity.ExpiresAt.ASC()).
				LIMIT(1000).
				FOR(pg.UPDATE().SKIP_LOCKED()),
		)
	studyActivity2 := table.StudyActivity.FromSchema("").AS("s")
	e := expired.ALIAS("e")
	stmt := pg.WITH(expired)(
		studyActivity2.DELETE().
			USING(e).
			WHERE(
				pg.AND(
					studyActivity2.ActorID.EQ(pg.StringColumn("actor_id").From(e)),
					studyActivity2.ClientEventID.EQ(pg.StringColumn("client_event_id").From(e)),
				),
			),
	)
	_, err := db.ExecStmt(ctx, p.pool, stmt)
	if err != nil {
		return err
	}
	studyActivityRate := table.StudyActivityRate.FromSchema("")
	expired2 := pg.CTE("expired").
		AS(
			pg.SELECT(studyActivityRate.ActorID.AS("actor_id")).
				FROM(studyActivityRate).
				WHERE(studyActivityRate.ExpiresAt.LT_EQ(db.ClockTimestamp())).
				ORDER_BY(studyActivityRate.ExpiresAt.ASC()).
				LIMIT(1000).
				FOR(pg.UPDATE().SKIP_LOCKED()),
		)
	studyActivityRate2 := table.StudyActivityRate.FromSchema("").AS("s")
	e2 := expired2.ALIAS("e")
	stmt2 := pg.WITH(expired2)(studyActivityRate2.DELETE().USING(e2).WHERE(studyActivityRate2.ActorID.EQ(pg.StringColumn("actor_id").From(e2))))
	_, err = db.ExecStmt(ctx, p.pool, stmt2)

	return err
}
