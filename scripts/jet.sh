#!/bin/sh
# Jet очищает выходной каталог: сначала генерируем и проверяем соседнюю копию.
set -eu
parent=internal/adapter/postgres
target=$parent/generated
mkdir -p "$parent"
work=$(mktemp -d "$parent/.jet.XXXXXXXX")
locked=false
cleanup() {
    if test -d "$work/old" && ! test -e "$target"; then mv "$work/old" "$target"; fi
    if "$locked"; then rmdir "$parent/.jet-install"; fi
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
mkdir "$work/new"
go run ./internal/cmd/jetgen "$work/new"

# Защита от подключения к пустой или частично мигрированной базе.
for name in catalog_projected_prerequisites catalog_projected_topics catalog_projection_inbox \
    catalog_projection_quarantine catalog_projection_retired catalog_projection_state \
    diagnostic_sessions evidence_replay_clock evidence_replay_entries \
    evidence_replay_history evidence_replay_outcomes evidence_replay_versions \
    goal_completion_checks goal_completion_outbox goal_completion_state \
    learner_availability learner_goal_requests learner_goals learning_evidence_inbox \
    learning_evidence_rejections learning_material_reads learning_outcome_history \
    learning_task_outcomes mastery_baselines mastery_observed_evidence mastery_policies \
    practice_goals resource_projection_checkpoints resource_projection_inbox \
    resource_projection_items resource_projection_retired resource_projection_topics \
    retention_checks saved_learning_plans study_activity study_activity_rate \
    study_plan_activity study_plan_assessments study_plan_explanations \
    study_plan_feedback study_plan_feedback_state study_plan_heads study_plan_items \
    study_plan_rebuilds study_plan_requests study_plan_resource_cooldowns \
    study_plan_versions; do
    for package in model table; do
        test -s "$work/new/$package/$name.go" || {
            echo "Missing generated $package/$name.go; check Recommendations migrations." >&2
            exit 1
        }
    done
done

for name in learning_independent_task_evidence mastery_baseline_evidence; do
    test -s "$work/new/model/$name.go" && test -s "$work/new/view/$name.go" || {
        echo "Missing generated view $name.go; check Recommendations migrations." >&2
        exit 1
    }
done

case "$1" in
    check) diff -ru "$target" "$work/new" ;;
    generate)
        mkdir "$parent/.jet-install" || { echo 'Jet installation already in progress' >&2; exit 1; }
        locked=true
        if test -e "$target"; then mv "$target" "$work/old"; fi
        mv "$work/new" "$target" ;;
    *) exit 2 ;;
esac
