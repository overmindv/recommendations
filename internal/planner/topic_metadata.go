package planner

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

func validTopicLearningMetadata(metadata *TopicLearningMetadata) bool {
	if metadata == nil {
		return true
	}
	if metadata.EstimatedMinutes != nil && (*metadata.EstimatedMinutes < 1 || *metadata.EstimatedMinutes > 1200) {
		return false
	}
	if len(metadata.Outcomes) > 8 {
		return false
	}
	seen := make(map[string]bool, len(metadata.Outcomes))
	for _, text := range metadata.Outcomes {
		if text == "" || text != strings.TrimSpace(text) || len(text) > 256 || !utf8.ValidString(text) ||
			strings.ContainsFunc(text, unicode.IsControl) {
			return false
		}
		key := strings.ToLower(text)
		if seen[key] {
			return false
		}
		seen[key] = true
	}

	return true
}

func copyTopicLearningMetadata(metadata *TopicLearningMetadata) *TopicLearningMetadata {
	if metadata == nil {
		return nil
	}
	result := &TopicLearningMetadata{
		Outcomes: append([]string{}, metadata.Outcomes...),
	}
	if metadata.EstimatedMinutes != nil {
		minutes := *metadata.EstimatedMinutes
		result.EstimatedMinutes = &minutes
	}

	return result
}
