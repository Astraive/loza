package alerts

import (
	"regexp"
	"strings"
)

var (
	// explicitTimestampFilterRe matches queries that already constrain timestamp
	// or call ago(...) so we don't duplicate or override user-specified windows.
	explicitTimestampFilterRe = regexp.MustCompile(`(?i)\b(timestamp\s*(?:>=|<=|>|<|=|\bbetween\b)|ago\s*\()`)
	// fromStageRe matches the leading `from <source>` pipeline stage.
	fromStageRe = regexp.MustCompile(`(?i)^\s*(from\s+[a-zA-Z_][a-zA-Z0-9_.-]*)(.*)$`)
)

// InjectRollingWindow enforces a monitor's rolling time window in LQL by
// injecting `| where timestamp >= ago(<window>)` immediately after the leading
// `from <source>` stage when window is not empty/"none" and the query does not
// already include an explicit timestamp filter.
func InjectRollingWindow(query, window string) string {
	trimmed := strings.TrimSpace(query)
	w := strings.TrimSpace(window)
	if trimmed == "" || w == "" || strings.EqualFold(w, "none") {
		return trimmed
	}
	if explicitTimestampFilterRe.MatchString(trimmed) {
		return trimmed
	}

	windowStage := "where timestamp >= ago(" + w + ")"
	if matches := fromStageRe.FindStringSubmatch(trimmed); len(matches) == 3 {
		head := strings.TrimSpace(matches[1])
		rest := strings.TrimSpace(matches[2])
		if rest == "" {
			return head + " | " + windowStage
		}
		if strings.HasPrefix(rest, "|") {
			return head + " | " + windowStage + " " + rest
		}
		return head + " | " + windowStage + " | " + rest
	}

	return trimmed + " | " + windowStage
}
