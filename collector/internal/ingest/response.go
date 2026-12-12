package ingest

import (
	"errors"
	"net/http"
)

var (
	// ErrRateLimited indicates that a batch was rejected due to rate limiting.
	ErrRateLimited = errors.New("rate_limited")
	// ErrCapacityExceeded indicates that a batch was rejected due to inflight or queue capacity limits.
	ErrCapacityExceeded = errors.New("capacity_exceeded")
)

// IsThrottledError reports whether err represents rate limiting or capacity throttling.
func IsThrottledError(err error) bool {
	return errors.Is(err, ErrRateLimited) || errors.Is(err, ErrCapacityExceeded)
}

const (
	StatusAccepted    = "accepted"
	StatusPartial     = "partial"
	StatusRejected    = "rejected"
	StatusInvalid     = "invalid"
	StatusQuarantined = "quarantined"
)

type EventAck struct {
	Index     int    `json:"index"`
	EventID   string `json:"event_id,omitempty"`
	Status    string `json:"status"`
	Retryable bool   `json:"retryable"`
	Reason    string `json:"reason"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Duplicate bool   `json:"duplicate,omitempty"`
}

type EventError struct {
	Index     int    `json:"index"`
	EventID   string `json:"event_id,omitempty"`
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

type Response struct {
	RequestID    string       `json:"request_id,omitempty"`
	Status       string       `json:"status,omitempty"`
	Accepted     int          `json:"accepted"`
	Rejected     int          `json:"rejected"`
	Duplicates   int          `json:"duplicates,omitempty"`
	Deduped      int          `json:"deduped,omitempty"`
	Invalid      int          `json:"invalid"`
	Quarantined  int          `json:"quarantined"`
	Errors       []EventError `json:"errors,omitempty"`
	Acks         []EventAck   `json:"acks,omitempty"`
	RetryAfterMS int          `json:"retry_after_ms,omitempty"`
	Reason       string       `json:"reason,omitempty"`
	Error        string       `json:"error,omitempty"`
}

func (r *Response) AddAccepted(index int, eventID string) {
	r.Accepted++
	r.Acks = append(r.Acks, EventAck{
		Index:     index,
		EventID:   eventID,
		Status:    StatusAccepted,
		Retryable: false,
		Reason:    StatusAccepted,
		Code:      StatusAccepted,
		Message:   "event accepted",
	})
}

func (r *Response) AddDuplicate(index int, eventID string) {
	r.Accepted++
	r.Duplicates++
	r.Deduped++
	r.Acks = append(r.Acks, EventAck{
		Index:     index,
		EventID:   eventID,
		Status:    StatusAccepted,
		Retryable: false,
		Reason:    "duplicate_event_id",
		Code:      "duplicate_event_id",
		Message:   "duplicate event accepted by idempotency",
		Duplicate: true,
	})
}

func (r *Response) AddInvalid(index int, eventID, code, message string) {
	r.Invalid++
	r.addError(index, eventID, code, message, false, StatusInvalid)
}

func (r *Response) AddQuarantined(index int, eventID, code, message string) {
	r.Quarantined++
	r.addError(index, eventID, code, message, false, StatusQuarantined)
}

func (r *Response) AddRejected(index int, eventID, code, message string, retryable bool) {
	r.Rejected++
	r.addError(index, eventID, code, message, retryable, StatusRejected)
}

func (r *Response) addError(index int, eventID, code, message string, retryable bool, status string) {
	if code == "" {
		code = status
	}
	if message == "" {
		message = code
	}
	r.Errors = append(r.Errors, EventError{
		Index:     index,
		EventID:   eventID,
		Code:      code,
		Message:   message,
		Retryable: retryable,
	})
	r.Acks = append(r.Acks, EventAck{
		Index:     index,
		EventID:   eventID,
		Status:    status,
		Retryable: retryable,
		Reason:    code,
		Code:      code,
		Message:   message,
	})
}

func (r *Response) Finalize() {
	switch {
	case r.Accepted > 0 && (r.Invalid > 0 || r.Rejected > 0 || r.Quarantined > 0):
		r.Status = StatusPartial
	case r.Accepted > 0:
		r.Status = StatusAccepted
	case r.Quarantined > 0:
		r.Status = StatusQuarantined
	case r.Invalid > 0:
		r.Status = StatusInvalid
	default:
		r.Status = StatusRejected
	}
}

// HasRetryableError reports whether any recorded event error is retryable.
func (r Response) HasRetryableError() bool {
	for _, e := range r.Errors {
		if e.Retryable {
			return true
		}
	}
	return r.Rejected > 0
}

// HTTPStatus maps ingest outcome counts to an HTTP status code using
// successStatus (e.g., 200 or 202) when no events failed or the batch is empty.
// A batch in which nothing was accepted due to failures never returns success.
func HTTPStatus(resp Response, successStatus int) int {
	status := successStatus
	switch {
	case resp.Accepted == 0 && resp.Invalid > 0 && resp.Rejected == 0 && resp.Quarantined == 0:
		status = http.StatusBadRequest
	case resp.Accepted == 0 && resp.Quarantined > 0 && resp.Invalid == 0 && resp.Rejected == 0:
		status = http.StatusUnprocessableEntity
	case resp.Accepted == 0 && resp.Rejected > 0:
		status = http.StatusServiceUnavailable
	case resp.Accepted > 0 && (resp.Invalid > 0 || resp.Rejected > 0 || resp.Quarantined > 0):
		status = http.StatusMultiStatus
	case resp.Accepted == 0 && (resp.Invalid > 0 || resp.Quarantined > 0):
		// Every event failed with a mix of invalid and quarantined outcomes.
		// Quarantined wins (matching Response.Finalize precedence), i.e. 422.
		status = http.StatusUnprocessableEntity
	}
	return status
}
