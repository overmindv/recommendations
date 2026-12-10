package planner

import (
	"testing"
	"time"

	"github.com/overmindv/recommendations/internal/ranking"
)

func TestBuildLearningPlanBudgetFallback(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		budget        int
		wantPractice  int
		longMinutes   int
		weeks         int
		expiringCheck bool
		wantMinutes   int
		wantReason    string
	}{
		{
			name:         "короткая практика оставляет время на проверку",
			budget:       42,
			longMinutes:  31,
			weeks:        1,
			wantPractice: 2,
			wantMinutes:  26,
		},
		{
			name:         "весь обычный план помещается",
			budget:       50,
			longMinutes:  31,
			weeks:        1,
			wantPractice: 3,
			wantMinutes:  47,
		},
		{
			name:          "короткая теория позволяет успеть до конца срока проверки",
			budget:        30,
			longMinutes:   25,
			weeks:         2,
			expiringCheck: true,
			wantPractice:  2,
			wantMinutes:   26,
		},
		{
			name:        "даже короткий план не помещается",
			budget:      24,
			longMinutes: 31,
			weeks:       1,
			wantReason:  unmetTimeBudget,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const topic = 20
			id := studyID(topic)
			long := testStudyResource(3, topic, StudyPractice, tt.longMinutes)
			now := time.Date(2026, 11, 16, 8, 0, 0, 0, time.UTC)
			check := testStudyResource(4, topic, StudyCheck, 8)
			policy := learningPolicy()
			theory := testStudyResource(1, topic, StudyTheory, 8)
			long.Difficulty = "medium"
			if tt.expiringCheck {
				check.DueReview = true
				check.ReviewExpiresAt = now.AddDate(0, 0, 7)
				long = testStudyResource(1, topic, StudyTheory, tt.longMinutes)
				theory = testStudyResource(5, topic, StudyTheory, 8)
				policy.Weights.Duration = 0
			}
			request := LearningRequest{
				TargetTopicIDs: []string{id},
				Topics: map[string]ranking.Topic{
					id: {},
				},
				Budget: StudyBudget{
					Timezone:         "UTC",
					AvailableMinutes: tt.budget,
					GoalMinutes:      tt.budget,
					MaxWeeks:         tt.weeks,
				},
				Ranking: policy,
				Resources: []StudyResource{
					theory,
					testStudyResource(2, topic, StudyPractice, 10),
					long,
					check,
				},
				DifficultyHints: map[string]int{
					id: 1,
				},
			}
			plan, err := BuildLearningPlan(t.Context(), now, request)
			if err != nil {
				t.Fatal(err)
			}
			if len(plan.Weeks) != tt.weeks {
				t.Fatalf("weeks = %d, want %d", len(plan.Weeks), tt.weeks)
			}
			week := plan.Weeks[0]
			if tt.wantReason != "" {
				if len(plan.UnmetOutcomes) != 1 || plan.UnmetOutcomes[0].Reason != tt.wantReason ||
					len(week.Items) != 0 || week.PlannedMinutes != 0 {
					t.Fatalf("unexpected incomplete plan: %+v", plan)
				}

				return
			}
			if len(plan.UnmetOutcomes) != 0 || week.PlannedMinutes != tt.wantMinutes ||
				len(week.Items) != 3 || week.Items[1].ID != studyID(tt.wantPractice) ||
				week.Items[0].Stage != StudyTheory || week.Items[1].Stage != StudyPractice || week.Items[2].Stage != StudyCheck {
				t.Fatalf("unexpected plan: %+v", plan)
			}
		})
	}
}
