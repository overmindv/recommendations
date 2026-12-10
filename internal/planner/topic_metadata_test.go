package planner

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestTopicLearningMetadataPreservesPlanAndDoesNotAliasInput(t *testing.T) {
	t.Parallel()

	in := base()
	before := build(t, in)
	minutes := 90
	in.Topics[0].LearningMetadata = &TopicLearningMetadata{
		EstimatedMinutes: &minutes,
		Outcomes:         []string{"Compare algorithms", "Estimate space complexity"},
	}
	got := build(t, in)
	if got.PolicyVersion != before.PolicyVersion || got.TotalMinutes != before.TotalMinutes ||
		!reflect.DeepEqual(got.Items, before.Items) || len(got.TopicInsights) != 1 {
		t.Fatal("topic metadata changed the practice plan")
	}
	metadata := got.TopicInsights[0].LearningMetadata
	if metadata == nil || !reflect.DeepEqual(metadata, in.Topics[0].LearningMetadata) {
		t.Fatal("topic metadata was not preserved")
	}
	*metadata.EstimatedMinutes = 91
	metadata.Outcomes[0] = "Changed response"
	if minutes != 90 || in.Topics[0].LearningMetadata.Outcomes[0] != "Compare algorithms" {
		t.Error("plan metadata aliases request memory")
	}
	if got.TopicInsights[0].AcceptedTasks != 0 || got.TopicInsights[0].RemainingToReadiness != ReadinessTasks {
		t.Error("catalog outcomes counted as verified learning")
	}
}

func TestTopicLearningMetadataValidation(t *testing.T) {
	t.Parallel()

	for _, example := range []struct {
		name     string
		metadata *TopicLearningMetadata
		valid    bool
	}{
		{
			name:  "absent",
			valid: true,
		},
		{
			name:     "empty",
			metadata: &TopicLearningMetadata{},
			valid:    true,
		},
		{
			name: "minimum",
			metadata: &TopicLearningMetadata{
				EstimatedMinutes: new(1),
			},
			valid: true,
		},
		{
			name: "maximum",
			metadata: &TopicLearningMetadata{
				EstimatedMinutes: new(1200),
			},
			valid: true,
		},
		{
			name: "zero",
			metadata: &TopicLearningMetadata{
				EstimatedMinutes: new(0),
			},
		},
		{
			name: "negative",
			metadata: &TopicLearningMetadata{
				EstimatedMinutes: new(-1),
			},
		},
		{
			name: "minutes overflow",
			metadata: &TopicLearningMetadata{
				EstimatedMinutes: new(1201),
			},
		},
		{
			name: "byte boundary",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{strings.Repeat("a", 256)},
			},
			valid: true,
		},
		{
			name: "long outcome",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{strings.Repeat("a", 257)},
			},
		},
		{
			name: "too many outcomes",
			metadata: &TopicLearningMetadata{
				Outcomes: make([]string, 9),
			},
		},
		{
			name: "empty outcome",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{""},
			},
		},
		{
			name: "spaces",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{" Compare algorithms "},
			},
		},
		{
			name: "control",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{"Compare\nalgorithms"},
			},
		},
		{
			name: "invalid UTF8",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{string([]byte{0xff})},
			},
		},
		{
			name: "duplicate",
			metadata: &TopicLearningMetadata{
				Outcomes: []string{"Compare", "compare"},
			},
		},
	} {
		t.Run(example.name, func(t *testing.T) {
			t.Parallel()

			in := base()
			in.Topics[0].LearningMetadata = example.metadata
			if err := Validate(in); (err == nil) != example.valid {
				t.Error("unexpected metadata validation result", err)
			}
		})
	}
}

func TestAbsentTopicLearningMetadataKeepsTheWireContract(t *testing.T) {
	t.Parallel()

	plan := build(t, base())
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "learning_metadata") {
		t.Error("absent optional metadata changed the response")
	}
}

func BenchmarkBuildTopicMetadata(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		b.Run(strconv.FormatBool(enabled), func(b *testing.B) {
			in := base()
			for index := 2; index <= MaxTopics; index++ {
				in.Topics = append(in.Topics, Topic{
					ID: id(index),
				})
			}
			for index := range in.Topics {
				in.Tasks = append(in.Tasks, task(index+200, index+1, "easy", "single_choice"))
				if enabled {
					outcomes := make([]string, 8)
					for number := range outcomes {
						outcomes[number] = "Compare algorithm " + strconv.Itoa(number)
					}
					in.Topics[index].LearningMetadata = &TopicLearningMetadata{
						EstimatedMinutes: new(1200),
						Outcomes:         outcomes,
					}
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Build(context.Background(), in); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
