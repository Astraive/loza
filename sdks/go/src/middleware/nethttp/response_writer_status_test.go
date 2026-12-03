package nethttp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestResponseWriterWriteHeaderFirstCallWins(t *testing.T) {
	wrapped, state := newResponseWriter(newBaseTestWriter())
	wrapped.WriteHeader(http.StatusAccepted)
	wrapped.WriteHeader(http.StatusInternalServerError)

	if state.statusCode != http.StatusAccepted {
		t.Fatalf("tracked status after repeated WriteHeader = %d, want %d", state.statusCode, http.StatusAccepted)
	}
	if !state.wroteHeader {
		t.Fatal("expected wroteHeader to be true after WriteHeader")
	}
}

func TestResponseWriterSwitchingProtocolsCommitsStatus(t *testing.T) {
	recorder := httptest.NewRecorder()
	wrapped, state := newResponseWriter(recorder)
	wrapped.WriteHeader(http.StatusSwitchingProtocols)
	wrapped.WriteHeader(http.StatusCreated)

	if recorder.Code != http.StatusSwitchingProtocols {
		t.Fatalf("response status = %d, want %d", recorder.Code, http.StatusSwitchingProtocols)
	}
	if state.statusCode != http.StatusSwitchingProtocols {
		t.Fatalf("tracked status = %d, want %d", state.statusCode, http.StatusSwitchingProtocols)
	}
}

func TestResponseWriterWriteHeaderAfterImplicitWriteIsIgnored(t *testing.T) {
	wrapped, state := newResponseWriter(newBaseTestWriter())
	if _, err := wrapped.Write([]byte("body")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	wrapped.WriteHeader(http.StatusInternalServerError)

	if state.statusCode != http.StatusOK {
		t.Fatalf("tracked status after WriteHeader following Write = %d, want %d", state.statusCode, http.StatusOK)
	}
}

func TestMiddlewareRepeatedWriteHeaderLogsFirstStatus(t *testing.T) {
	store := configureMemoryStore(t)
	h := Middleware()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		w.WriteHeader(http.StatusInternalServerError)
	}))

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/repeated-header", nil)
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusAccepted {
		t.Fatalf("response status = %d, want %d", rr.Code, http.StatusAccepted)
	}
	ev := singleEvent(t, store)
	if ev.StatusCode != http.StatusAccepted {
		t.Fatalf("event status_code = %d, want %d (first WriteHeader wins)", ev.StatusCode, http.StatusAccepted)
	}
}

func TestMiddlewareRetainsFinalStatusAfterEarlyHintsAndNormalResponses(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string
		writeHints bool
	}{
		{name: "103 then created", statusCode: http.StatusCreated, body: "created", writeHints: true},
		{name: "ordinary accepted", statusCode: http.StatusAccepted, body: "accepted"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := configureMemoryStore(t)
			server := httptest.NewServer(Middleware()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.writeHints {
					w.WriteHeader(http.StatusEarlyHints)
				}
				w.WriteHeader(tc.statusCode)
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, tc.body)
			})))
			defer server.Close()

			response, err := server.Client().Get(server.URL)
			if err != nil {
				t.Fatalf("GET: %v", err)
			}
			body, err := io.ReadAll(response.Body)
			if closeErr := response.Body.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				t.Fatalf("read response body: %v", err)
			}
			if response.StatusCode != tc.statusCode {
				t.Fatalf("served status = %d, want %d", response.StatusCode, tc.statusCode)
			}
			if string(body) != tc.body {
				t.Fatalf("served body = %q, want %q", body, tc.body)
			}

			ev := singleEvent(t, store)
			if ev.StatusCode != tc.statusCode {
				t.Fatalf("event status_code = %d, want %d", ev.StatusCode, tc.statusCode)
			}
			if got := mustInt64Attr(t, ev, "response_bytes"); got != int64(len(tc.body)) {
				t.Fatalf("response_bytes = %d, want %d", got, len(tc.body))
			}
		})
	}
}

func TestMiddlewareFlushAfterEarlyHintsCommitsImplicitStatus(t *testing.T) {
	store := configureMemoryStore(t)
	server := httptest.NewServer(Middleware()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("response writer does not implement http.Flusher")
			return
		}
		flusher.Flush()
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "created")
	})))
	defer server.Close()

	response, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	if closeErr := response.Body.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("served status = %d, want %d", response.StatusCode, http.StatusOK)
	}
	if string(body) != "created" {
		t.Fatalf("served body = %q, want %q", body, "created")
	}

	ev := singleEvent(t, store)
	if ev.StatusCode != response.StatusCode {
		t.Fatalf("event status_code = %d, want served status %d", ev.StatusCode, response.StatusCode)
	}
}
