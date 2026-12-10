package ranking

import (
	"slices"
	"testing"
)

func TestFilterCandidatesRequiresVerifiedPrerequisites(t *testing.T) {
	t.Parallel()

	candidate := Candidate{
		ResourceKey: ResourceKey{
			Kind:       Practice,
			ID:         "task",
			RevisionID: "v1",
		},
		TopicID:   "advanced",
		Minutes:   5,
		Available: true,
	}
	tests := []struct {
		name      string
		knowledge *Knowledge
		wantCount int
		want      Filters
	}{
		{
			name: "низкая оценка",
			knowledge: &Knowledge{
				ScoreBPS:   3000,
				Sufficient: true,
			},
			want: Filters{
				Prerequisites: 1,
			},
		},
		{
			name: "высокая оценка без подтверждения",
			knowledge: &Knowledge{
				ScoreBPS: 10000,
			},
			want: Filters{
				Prerequisites: 1,
			},
		},
		{
			name: "нет оценки",
			want: Filters{
				Prerequisites: 1,
			},
		},
		{
			name: "подтверждённая оценка ровно на пороге",
			knowledge: &Knowledge{
				ScoreBPS:   8000,
				Sufficient: true,
			},
			wantCount: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			input := Request{
				Topics: map[string]Topic{
					"intro": {Knowledge: tt.knowledge},
					"advanced": {
						Prerequisites: []string{"intro"},
					},
					"unknown": {Prerequisites: []string{"missing"}},
				},
				Candidates:    []Candidate{candidate},
				BudgetMinutes: 10,
			}
			got, filters, err := filterCandidates(input, 8000)
			if err != nil || len(got) != tt.wantCount || filters != tt.want {
				t.Fatalf("candidates = %v, filters = %+v, error = %v; want count = %d, filters = %+v",
					got, filters, err, tt.wantCount, tt.want)
			}
			if tt.wantCount > 0 && input.Candidates[got[0]].ResourceKey != candidate.ResourceKey {
				t.Fatal("unexpected candidate:", got)
			}
		})
	}
}

func TestFilterCandidatesRejectsUnavailableOrUnusableResources(t *testing.T) {
	t.Parallel()

	input := Request{
		BudgetMinutes:    10,
		Topics:           map[string]Topic{"topic": {}},
		AllowedLanguages: []string{"python"},
	}
	short := Candidate{
		ResourceKey: ResourceKey{
			Kind:       Practice,
			ID:         "task",
			RevisionID: "v1",
		},
		TopicID:   "topic",
		Minutes:   3,
		Available: true,
	}
	input.Candidates = []Candidate{
		{
			ResourceKey: short.ResourceKey,
			TopicID:     "outside",
			Available:   true,
			Minutes:     1,
		},
		{
			ResourceKey: short.ResourceKey,
			TopicID:     "topic",
			Available:   false,
			Minutes:     1,
		},
		{
			ResourceKey: short.ResourceKey,
			TopicID:     "topic",
			Available:   true,
			Languages:   []string{"go"},
			Minutes:     1,
		},
		{
			ResourceKey: short.ResourceKey,
			TopicID:     "topic",
			Available:   true,
			Recent:      true,
			Minutes:     1,
			DueReview:   true,
		},
		{
			ResourceKey:   short.ResourceKey,
			TopicID:       "topic",
			Available:     true,
			AlreadySolved: true,
			Minutes:       1,
		},
		{
			ResourceKey: short.ResourceKey,
			TopicID:     "topic",
			Available:   true,
			Minutes:     11,
		},
		{
			ResourceKey: short.ResourceKey,
			TopicID:     "topic",
			Available:   true,
		},
	}
	got, filters, err := filterCandidates(input, 8000)
	want := Filters{
		OutOfScope:  1,
		Unavailable: 1,
		Language:    1,
		Seen:        2,
		Budget:      2,
	}
	if err != nil || len(got) != 0 || filters != want {
		t.Fatal("unexpected filtered candidates:", got, filters, err)
	}
	short.Languages = []string{"go", "python"}
	input.Candidates = append(input.Candidates, short)
	got, filters, err = filterCandidates(input, 8000)
	if err != nil || len(got) != 1 || !slices.Equal(input.Candidates[got[0]].Languages, short.Languages) || filters != want {
		t.Fatal("eligible candidate was not returned:", got, filters, err)
	}
}
