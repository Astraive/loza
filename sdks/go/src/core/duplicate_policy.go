package core

import "fmt"

func applyDuplicateFieldPolicy(ev *Event, policy DuplicateFieldPolicy) error {
	if ev == nil {
		return nil
	}

	if policy == DropDuplicateAttr { //nolint:staticcheck // preserve legacy numeric value 3
		policy = CanonicalWins
	}
	if policy == KeepBoth {
		return nil
	}

	ev.MuLock()
	defer ev.MuUnlock()

	// Check under the lock: reading the ev.Attrs slice header without ev.mu
	// races with concurrent setters such as AddAttrs.
	if len(ev.Attrs) == 0 {
		return nil
	}

	firstCanonical := -1
	for i := range ev.Attrs {
		if isCanonicalKey(ev.Attrs[i].Key) {
			firstCanonical = i
			break
		}
	}
	if firstCanonical < 0 {
		return nil
	}

	switch policy {
	case ErrorOnDuplicate:
		return &DuplicateFieldError{Key: ev.Attrs[firstCanonical].Key}
	case CanonicalWins:
		writeIdx := firstCanonical
		for i := firstCanonical + 1; i < len(ev.Attrs); i++ {
			if !isCanonicalKey(ev.Attrs[i].Key) {
				ev.Attrs[writeIdx] = ev.Attrs[i]
				writeIdx++
			}
		}
		clear(ev.Attrs[writeIdx:])
		ev.Attrs = ev.Attrs[:writeIdx]
		return nil
	case UserWins:
		writeIdx := firstCanonical
		for i := firstCanonical; i < len(ev.Attrs); i++ {
			a := ev.Attrs[i]
			// Keep the canonical key when applyCanonical does not consume it:
			// the encoder already places every extra attr under a single
			// top-level "attrs" object. Prefixing with "attrs." here would
			// make the dot-expanding encoder nest a second "attrs" object
			// (attrs.attrs.<key>).
			if !isCanonicalKey(a.Key) || !ev.applyCanonical(a) {
				ev.Attrs[writeIdx] = a
				writeIdx++
			}
		}
		clear(ev.Attrs[writeIdx:])
		ev.Attrs = ev.Attrs[:writeIdx]
		return nil
	default:
		return fmt.Errorf("loza: unknown duplicate field policy %d", policy)
	}
}
