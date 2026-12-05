package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/astraive/loza/cortex/internal/models"
)

func TestDocumentedEventIngestionBodiesDecodeAndValidate(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join("..", "..", "docs", "api-reference.md"))
	if err != nil {
		t.Fatal(err)
	}
	document := string(doc)

	decodeAndValidate := func(t *testing.T, body []byte) models.Event {
		t.Helper()
		var event models.Event
		if err := json.Unmarshal(body, &event); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		if err := event.Validate(); err != nil {
			t.Fatalf("validate event: %v", err)
		}
		return event
	}

	t.Run("single event", func(t *testing.T) {
		event := decodeAndValidate(t, documentedRequestBody(t, document, "### POST /events"))
		if event.Attrs["status_code"] != float64(500) {
			t.Fatalf("event attrs = %v, want documented attrs", event.Attrs)
		}
	})


	t.Run("batch events", func(t *testing.T) {
		body := documentedRequestBody(t, document, "### POST /events/batch")
		var batch struct {
			Events []json.RawMessage `json:"events"`
		}
		if err := json.Unmarshal(body, &batch); err != nil {
			t.Fatalf("decode batch: %v", err)
		}
		if len(batch.Events) == 0 {
			t.Fatal("documented batch contains no events")
		}
		for i, event := range batch.Events {
			t.Run(strconv.Itoa(i+1), func(t *testing.T) {
				decodeAndValidate(t, event)
			})
		}
	})

	t.Run("JSONL events", func(t *testing.T) {
		decoded := 0
		for i, line := range strings.Split(string(documentedRequestBody(t, document, "### POST /events/jsonl")), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			decoded++
			t.Run(strconv.Itoa(i+1), func(t *testing.T) {
				decodeAndValidate(t, []byte(line))
			})
		}
		if decoded == 0 {
			t.Fatal("documented JSONL body contains no events")
		}
	})
}

func documentedRequestBody(t *testing.T, document, heading string) []byte {
	t.Helper()
	start := strings.Index(document, heading)
	if start < 0 {
		t.Fatalf("API reference is missing %q", heading)
	}
	section := document[start:]
	if end := strings.Index(section[len(heading):], "\n### "); end >= 0 {
		section = section[:len(heading)+end]
	}
	request := strings.Index(section, "**Request Body**")
	if request < 0 {
		t.Fatalf("API reference section %q is missing a request body", heading)
	}
	requestBody := section[request:]
	fence := strings.Index(requestBody, "```")
	if fence < 0 {
		t.Fatalf("API reference section %q is missing a fenced request body", heading)
	}
	contentStart := strings.Index(requestBody[fence:], "\n")
	if contentStart < 0 {
		t.Fatalf("API reference section %q has an invalid request body fence", heading)
	}
	contentStart += fence + 1
	contentEnd := strings.Index(requestBody[contentStart:], "```")
	if contentEnd < 0 {
		t.Fatalf("API reference section %q has an unterminated request body fence", heading)
	}
	return []byte(requestBody[contentStart : contentStart+contentEnd])
}
