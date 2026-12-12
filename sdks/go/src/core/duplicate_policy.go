package core

import (
	"fmt"
	"os"
)

func applyStrictModeCollisionPolicy(ev *Event, mode StrictMode) error {
	if ev == nil {
		return nil
	}

	ev.MuLock()
	defer ev.MuUnlock()

	// Check under the lock: reading the ev.Attrs slice header without ev.mu
	// races with concurrent setters such as AddAttrs.
	if len(ev.Attrs) == 0 {
		return nil
	}

	out := make([]Attr, 0, len(ev.Attrs))
	for _, a := range ev.Attrs {
		if !isCanonicalKey(a.Key) {
			out = append(out, a)
			continue
		}

		switch mode {
		case StrictModeEnforce:
			return &DuplicateFieldError{Key: a.Key}
		case StrictModeWarn, "":
			fmt.Fprintf(os.Stderr, "loza: warning: custom attribute %q collides with canonical field; keeping canonical value and dropping custom attribute\n", a.Key)
			continue
		case StrictModeOff:
			continue
		default:
			return fmt.Errorf("loza: invalid strictMode %q", mode)
		}
	}

	ev.Attrs = out
	return nil
}

func applyDuplicateFieldPolicy(ev *Event, policy DuplicateFieldPolicy) error {
	switch policy {
	case ErrorOnDuplicate:
		return applyStrictModeCollisionPolicy(ev, StrictModeEnforce)
	case CanonicalWins, UserWins, KeepBoth, DropDuplicateAttr: //nolint:staticcheck // preserve legacy numeric value 3
		return applyStrictModeCollisionPolicy(ev, StrictModeWarn)
	default:
		return fmt.Errorf("loza: unknown duplicate field policy %d", policy)
	}
}
