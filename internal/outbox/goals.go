package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
	"github.com/overmindv/recommendations/pkg/api/goalcompletion"
	"github.com/twmb/franz-go/pkg/kgo"
)

const goalBatchSize = 16

type goalRecord struct {
	id      string
	goal    string
	token   string
	payload []byte
}

type goalProducer interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
}

type GoalPublisher struct {
	pool     *pgxpool.Pool
	producer goalProducer
	log      *slog.Logger
}

func NewGoalPublisher(pool *pgxpool.Pool, producer *kgo.Client, log *slog.Logger) *GoalPublisher {
	return &GoalPublisher{
		pool:     pool,
		producer: producer,
		log:      log,
	}
}

func (p *GoalPublisher) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		found, err := p.Step(ctx)
		if err == nil && found {
			continue
		}
		if err != nil && ctx.Err() == nil {
			p.log.Warn("goal completion publication will retry")
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}

	return nil
}

func claimGoalEvents() pg.Statement {
	events := table.GoalCompletionOutbox.FromSchema("").AS("e")
	earlier := table.GoalCompletionOutbox.FromSchema("").AS("earlier")
	// Литерал -infinity совпадает с выражением индекса готовых событий.
	never := pg.RawTimestampz("'-infinity'::timestamptz")
	readyAt := pg.TimestampzExp(pg.GREATEST(events.ReadyAt, pg.COALESCE(events.LeasedUntil, never)))
	hasEarlier := pg.EXISTS(earlier.SELECT(pg.RawInt("1")).WHERE(pg.AND(
		earlier.GoalID.EQ(events.GoalID),
		earlier.CompletionVersion.LT(events.CompletionVersion),
		earlier.PublishedAt.IS_NULL(),
	)))
	ready := pg.CTE("ready").AS(
		events.SELECT(events.EventID.AS("event_id")).
			WHERE(pg.AND(events.PublishedAt.IS_NULL(), readyAt.LT_EQ(db.StatementTimestamp()), pg.NOT(hasEarlier))).
			ORDER_BY(readyAt.ASC(), events.GoalID.ASC()).
			FETCH_FIRST(pg.Int(int64(goalBatchSize))).ROWS_ONLY().
			FOR(pg.UPDATE().OF(events).SKIP_LOCKED()),
	)
	leased := pg.CTE("leased").
		AS(
			events.UPDATE(events.LeaseToken, events.LeasedUntil).
				SET(pg.StringExp(pg.Func("gen_random_uuid")), pg.BinaryOperator(db.StatementTimestamp(), pg.INTERVAL(30, pg.SECOND), "+")).
				FROM(ready).
				WHERE(events.EventID.EQ(pg.StringColumn("event_id").From(ready))).
				RETURNING(
					events.EventID.AS("event_id"),
					events.GoalID.AS("goal_id"),
					events.LeaseToken.AS("lease_token"),
					events.Payload.AS("payload"),
				),
		)

	return pg.WITH(ready, leased)(
		pg.SELECT(
			pg.CAST(pg.StringColumn("event_id").From(leased)).AS_TEXT(),
			pg.CAST(pg.StringColumn("goal_id").From(leased)).AS_TEXT(),
			pg.CAST(pg.StringColumn("lease_token").From(leased)).AS_TEXT(),
			pg.ByteaColumn("payload").From(leased),
		).
			FROM(leased),
	)
}

func (p *GoalPublisher) claim(ctx context.Context) ([]goalRecord, error) {
	rows, err := db.QueryRows(ctx, p.pool, claimGoalEvents())
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (goalRecord, error) {
		var event goalRecord
		err := row.Scan(&event.id, &event.goal, &event.token, &event.payload)

		return event, err
	})
}

func (p *GoalPublisher) Step(ctx context.Context) (bool, error) {
	claim, done := context.WithTimeout(ctx, 3*time.Second)
	work, err := p.claim(claim)
	done()
	if err != nil || len(work) == 0 {
		return false, err
	}
	messages := make([]*kgo.Record, 0, len(work))
	byMessage := make(map[*kgo.Record]goalRecord, len(work))
	for _, event := range work {
		msg := &kgo.Record{
			Topic: goalcompletion.Topic,
			Key:   []byte(event.goal),
			Value: event.payload,
		}
		messages = append(messages, msg)
		byMessage[msg] = event
	}
	send, sent := context.WithTimeout(ctx, 8*time.Second)
	receipts := p.producer.ProduceSync(send, messages...)
	sent()
	batch := &pgx.Batch{}
	var failed bool
	for _, receipt := range receipts {
		event := byMessage[receipt.Record]
		failed = failed || receipt.Err != nil
		goalCompletionOutbox := table.GoalCompletionOutbox.FromSchema("")
		stmt := goalCompletionOutbox.UPDATE(
			goalCompletionOutbox.LeaseToken,
			goalCompletionOutbox.LeasedUntil,
			goalCompletionOutbox.PublishedAt,
			goalCompletionOutbox.ReadyAt,
		).
			SET(
				pg.NULL,
				pg.NULL,
				pg.CASE().WHEN(db.Param(receipt.Err == nil)).THEN(db.StatementTimestamp()).ELSE(pg.NULL),
				pg.CASE().
					WHEN(db.Param(receipt.Err == nil)).
					THEN(goalCompletionOutbox.ReadyAt).
					ELSE(pg.BinaryOperator(db.StatementTimestamp(), pg.INTERVAL(5, pg.SECOND), "+")),
			).
			WHERE(
				pg.AND(
					goalCompletionOutbox.EventID.EQ(pg.StringExp(db.Param(event.id))),
					goalCompletionOutbox.LeaseToken.EQ(pg.StringExp(db.Param(event.token))),
					goalCompletionOutbox.PublishedAt.IS_NULL(),
				),
			)
		db.Queue(batch, stmt)
	}
	finish, finished := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer finished()
	if err := p.pool.SendBatch(finish, batch).Close(); err != nil {
		return true, err
	}
	if failed {
		return true, errors.New("goal completion delivery failed")
	}

	return true, nil
}
