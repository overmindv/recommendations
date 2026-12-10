package savedplans

import (
	"context"
	"encoding/json"
	"errors"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	db "github.com/overmindv/recommendations/internal/adapter/postgres"
	"github.com/overmindv/recommendations/internal/adapter/postgres/generated/table"
)

type Store interface {
	Get(context.Context, string, string) (Plan, error)
	List(context.Context, string) ([]Plan, error)
	Create(context.Context, string, Input) (Plan, error)
	Change(context.Context, string, string, string, Input) (Plan, error)
	Clone(context.Context, string, string, string) (Plan, error)
}
type Postgres struct {
	Pool *pgxpool.Pool
}

func scan(row pgx.Row) (Plan, error) {
	var p Plan
	var raw []byte
	err := row.Scan(&p.ID, &p.Owner, &raw, &p.Public, &p.Revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ErrNotFound
	}
	if err != nil {
		return p, err
	}
	err = json.Unmarshal(raw, &p.Document)

	return p, err
}

func (p *Postgres) Get(ctx context.Context, id, actor string) (Plan, error) {
	savedLearningPlans := table.SavedLearningPlans.FromSchema("")
	stmt := pg.SELECT(
		savedLearningPlans.ID,
		savedLearningPlans.OwnerID,
		savedLearningPlans.Document,
		savedLearningPlans.IsPublic,
		savedLearningPlans.Revision,
	).
		FROM(savedLearningPlans).
		WHERE(
			pg.AND(
				savedLearningPlans.ID.EQ(pg.StringExp(db.Param(id))),
				pg.OR(pg.CAST(savedLearningPlans.OwnerID).AS_TEXT().EQ(pg.StringExp(db.Param(actor))), savedLearningPlans.IsPublic),
			),
		)
	plan, err := scan(db.QueryRow(ctx, p.Pool, stmt))

	return Expose(plan, actor), err
}
func (p *Postgres) List(ctx context.Context, actor string) ([]Plan, error) {
	savedLearningPlans := table.SavedLearningPlans.FromSchema("")
	stmt := pg.SELECT(
		savedLearningPlans.ID,
		savedLearningPlans.OwnerID,
		savedLearningPlans.Document,
		savedLearningPlans.IsPublic,
		savedLearningPlans.Revision,
	).
		FROM(savedLearningPlans).
		WHERE(pg.CAST(savedLearningPlans.OwnerID).AS_TEXT().EQ(pg.StringExp(db.Param(actor)))).
		ORDER_BY(savedLearningPlans.UpdatedAt.DESC()).
		LIMIT(50)
	rows, err := db.QueryRows(ctx, p.Pool, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Plan{}
	for rows.Next() {
		plan, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, Summary(Expose(plan, actor)))
	}

	return result, rows.Err()
}
func (p *Postgres) Create(ctx context.Context, actor string, in Input) (Plan, error) {
	in.Document = Reset(in.Document)
	if len(in.Document.Materials)+len(in.Document.Tasks) == 0 {
		return Plan{}, ErrInvalid
	}
	if err := Validate(in.Document); err != nil {
		return Plan{}, err
	}
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return Plan{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	plan, err := create(ctx, tx, actor, in)
	if err != nil {
		return Plan{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return Plan{}, err
	}

	return plan, nil
}
func create(ctx context.Context, tx pgx.Tx, actor string, in Input) (Plan, error) {
	// Лимит проверяется под общим для владельца lock, включая повторные запросы.
	stmt := pg.SELECT(pg.Func("pg_advisory_xact_lock", pg.Func("hashtextextended", db.Param(actor), pg.RawInt("0"))))
	if _, err := db.ExecStmt(ctx, tx, stmt); err != nil {
		return Plan{}, err
	}
	savedLearningPlans := table.SavedLearningPlans.FromSchema("")
	stmt2 := pg.SELECT(
		savedLearningPlans.ID,
		savedLearningPlans.OwnerID,
		savedLearningPlans.Document,
		savedLearningPlans.IsPublic,
		savedLearningPlans.Revision,
	).
		FROM(savedLearningPlans).
		WHERE(savedLearningPlans.ID.EQ(pg.StringExp(db.Param(in.ID))))
	existing, err := scan(db.QueryRow(ctx, tx, stmt2))
	if err == nil {
		if existing.Owner != actor {
			return Plan{}, ErrNotFound
		}

		return Expose(existing, actor), nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Plan{}, err
	}
	var count int
	savedLearningPlans2 := table.SavedLearningPlans.FromSchema("")
	stmt3 := pg.SELECT(pg.COUNT(pg.STAR)).FROM(savedLearningPlans2).WHERE(savedLearningPlans2.OwnerID.EQ(pg.StringExp(db.Param(actor))))
	if err = db.QueryRow(ctx, tx, stmt3).Scan(&count); err != nil {
		return Plan{}, err
	}
	if count >= 50 {
		return Plan{}, ErrLimit
	}
	raw, _ := json.Marshal(in.Document)
	savedLearningPlans3 := table.SavedLearningPlans.FromSchema("")
	stmt4 := savedLearningPlans3.INSERT(savedLearningPlans3.ID, savedLearningPlans3.OwnerID, savedLearningPlans3.Document).
		VALUES(in.ID, actor, raw).
		RETURNING(
			savedLearningPlans3.ID,
			savedLearningPlans3.OwnerID,
			savedLearningPlans3.Document,
			savedLearningPlans3.IsPublic,
			savedLearningPlans3.Revision,
		)
	plan, err := scan(db.QueryRow(ctx, tx, stmt4))
	if err != nil {
		return Plan{}, err
	}

	return Expose(plan, actor), nil
}
func (p *Postgres) Change(ctx context.Context, id, actor, op string, in Input) (Plan, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return Plan{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	savedLearningPlans := table.SavedLearningPlans.FromSchema("")
	stmt := pg.SELECT(
		savedLearningPlans.ID,
		savedLearningPlans.OwnerID,
		savedLearningPlans.Document,
		savedLearningPlans.IsPublic,
		savedLearningPlans.Revision,
	).
		FROM(savedLearningPlans).
		WHERE(
			pg.AND(
				savedLearningPlans.ID.EQ(pg.StringExp(db.Param(id))),
				pg.CAST(savedLearningPlans.OwnerID).AS_TEXT().EQ(pg.StringExp(db.Param(actor))),
			),
		).
		FOR(pg.UPDATE())
	plan, err := scan(db.QueryRow(ctx, tx, stmt))
	if err != nil {
		return Plan{}, err
	}
	if in.Revision != plan.Revision {
		return Plan{}, ErrConflict
	}
	switch op {
	case "visibility":
		plan.Public = in.Public
	case "material":
		if !validStatus(in.Status) {
			return Plan{}, ErrInvalid
		}
		found := false
		for i := range plan.Document.Materials {
			if plan.Document.Materials[i].ID == in.MaterialID {
				plan.Document.Materials[i].Status = in.Status
				found = true
			}
		}
		if !found {
			return Plan{}, ErrNotFound
		}
	case "remove_task":
		found := false
		tasks := []Task{}
		for _, task := range plan.Document.Tasks {
			if task.ID == in.TaskID {
				found = true
			} else {
				tasks = append(tasks, task)
			}
		}
		if !found {
			return Plan{}, ErrNotFound
		}
		plan.Document.Tasks = tasks
		plan.Document.ExcludedTaskIDs = append(plan.Document.ExcludedTaskIDs, in.TaskID)
	case "refresh":
		if err = Validate(in.Document); err != nil {
			return Plan{}, err
		}
		plan.Document, err = Merge(plan.Document, in.Document)
		if err != nil {
			return Plan{}, err
		}
	default:
		return Plan{}, ErrInvalid
	}
	raw, _ := json.Marshal(plan.Document)
	savedLearningPlans2 := table.SavedLearningPlans.FromSchema("")
	stmt2 := savedLearningPlans2.UPDATE(
		savedLearningPlans2.Document,
		savedLearningPlans2.IsPublic,
		savedLearningPlans2.Revision,
		savedLearningPlans2.UpdatedAt,
	).
		SET(db.Param(raw), db.Param(plan.Public), savedLearningPlans2.Revision.ADD(pg.RawInt("1")), pg.NOW()).
		WHERE(
			pg.AND(
				savedLearningPlans2.ID.EQ(pg.StringExp(db.Param(id))),
				savedLearningPlans2.Revision.EQ(pg.IntExp(db.Param(in.Revision))),
			),
		).
		RETURNING(
			savedLearningPlans2.ID,
			savedLearningPlans2.OwnerID,
			savedLearningPlans2.Document,
			savedLearningPlans2.IsPublic,
			savedLearningPlans2.Revision,
		)
	plan, err = scan(db.QueryRow(ctx, tx, stmt2))
	if err != nil {
		return Plan{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return Plan{}, err
	}

	return Expose(plan, actor), nil
}

func (p *Postgres) Clone(ctx context.Context, id, actor, newID string) (Plan, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return Plan{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	savedLearningPlans := table.SavedLearningPlans.FromSchema("")
	stmt := pg.SELECT(
		savedLearningPlans.ID,
		savedLearningPlans.OwnerID,
		savedLearningPlans.Document,
		savedLearningPlans.IsPublic,
		savedLearningPlans.Revision,
	).
		FROM(savedLearningPlans).
		WHERE(
			pg.AND(
				savedLearningPlans.ID.EQ(pg.StringExp(db.Param(id))),
				pg.OR(pg.CAST(savedLearningPlans.OwnerID).AS_TEXT().EQ(pg.StringExp(db.Param(actor))), savedLearningPlans.IsPublic),
			),
		).
		FOR(pg.SHARE())
	source, err := scan(db.QueryRow(ctx, tx, stmt))
	if err != nil {
		return Plan{}, err
	}
	plan, err := create(ctx, tx, actor, Input{
		ID:       newID,
		Document: Reset(source.Document),
	})
	if err != nil {
		return Plan{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return Plan{}, err
	}

	return plan, nil
}
