package outbox

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestPostgresGoalClaimUsesReadyIndexInGenericPlan(t *testing.T) {
	t.Parallel()

	pool := goalOutboxDB(t)
	ctx := t.Context()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, setting := range []string{
		"SET LOCAL plan_cache_mode = force_generic_plan",
		"SET LOCAL enable_seqscan = off",
		"SET LOCAL enable_sort = off",
	} {
		if _, err := tx.Exec(ctx, setting); err != nil {
			t.Fatal(err)
		}
	}
	query, args := claimGoalEvents().Sql()
	if len(args) != 1 || args[0] != int64(goalBatchSize) {
		t.Fatalf("expected only a bound batch size, got %v", args)
	}
	//nolint:gosec // SQL получен из Jet; в текст не попадают значения запроса.
	if _, err := tx.Exec(ctx, "PREPARE goal_claim AS "+query); err != nil {
		t.Fatal(err)
	}
	var plan []byte
	if err := tx.QueryRow(ctx, "EXPLAIN (FORMAT JSON) EXECUTE goal_claim(16)").Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(plan), "goal_completion_outbox_ready_idx") {
		t.Fatalf("generic plan did not use the ready index:\n%s", plan)
	}
}
