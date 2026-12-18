use super::super::clock::unix_millis;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

type IdGenerator = Box<dyn Fn() -> String + Send + Sync>;
// Stored behind an `Arc` so the generator can be cloned out of the slot and
// invoked after the borrow has been released. `Box<dyn Fn>` is not `Clone`, so
// cloning the box itself is not possible.
type SharedIdGenerator = Arc<dyn Fn() -> String + Send + Sync>;

thread_local! {
    // The generator override is a testkit/testing hook. Keeping it per-thread
    // prevents one test's custom (or panicking) generator from leaking into a
    // different test that happens to run concurrently on another thread.
    static CUSTOM_ID_GEN: RefCell<Option<SharedIdGenerator>> = RefCell::new(None);
}
static ID_COUNTER: AtomicU64 = AtomicU64::new(0);
static UUIDV7_STATE: Mutex<(u64, u16)> = Mutex::new((0, 0));

/// Generate a monotonic RFC 9562 UUIDv7 string (`xxxxxxxx-xxxx-7xxx-yxxx-xxxxxxxxxxxx`).
fn generate_uuidv7() -> String {
    let now_ms = unix_millis() as u64;
    let (ts_ms, rand_a) = {
        let mut state = UUIDV7_STATE.lock().unwrap_or_else(|e| e.into_inner());
        if now_ms > state.0 {
            state.0 = now_ms;
            state.1 = fastrand::u16(..) & 0x0fff;
        } else if state.1 < 0x0fff {
            state.1 += 1;
        } else {
            state.0 = state.0.saturating_add(1);
            state.1 = 0;
        }
        (state.0, state.1)
    };

    let rand_b = fastrand::u64(..) & 0x3fff_ffff_ffff_ffff;
    let mut bytes = [0u8; 16];
    // 48-bit big-endian Unix timestamp in milliseconds
    bytes[0] = ((ts_ms >> 40) & 0xff) as u8;
    bytes[1] = ((ts_ms >> 32) & 0xff) as u8;
    bytes[2] = ((ts_ms >> 24) & 0xff) as u8;
    bytes[3] = ((ts_ms >> 16) & 0xff) as u8;
    bytes[4] = ((ts_ms >> 8) & 0xff) as u8;
    bytes[5] = (ts_ms & 0xff) as u8;
    // Version 7 (0111) + 12-bit rand_a
    bytes[6] = 0x70 | (((rand_a >> 8) & 0x0f) as u8);
    bytes[7] = (rand_a & 0xff) as u8;
    // Variant 10 + 62-bit rand_b
    bytes[8] = 0x80 | (((rand_b >> 56) & 0x3f) as u8);
    bytes[9] = ((rand_b >> 48) & 0xff) as u8;
    bytes[10] = ((rand_b >> 40) & 0xff) as u8;
    bytes[11] = ((rand_b >> 32) & 0xff) as u8;
    bytes[12] = ((rand_b >> 24) & 0xff) as u8;
    bytes[13] = ((rand_b >> 16) & 0xff) as u8;
    bytes[14] = ((rand_b >> 8) & 0xff) as u8;
    bytes[15] = (rand_b & 0xff) as u8;

    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6], bytes[7],
        bytes[8], bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    )
}

/// Build a unique, prefixed identifier for request IDs.
fn generate_id(prefix: &str) -> String {
    let seq = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let random = fastrand::u64(..);
    format!("{}_{}_{:x}_{:x}", prefix, unix_millis(), seq, random)
}

pub fn new_event_id() -> String {
    // Clone the generator out and release the borrow before invoking it: a
    // reentrant generator may call `set_id_generator`/`reset_id_generator`.
    let gen = CUSTOM_ID_GEN.with(|slot| (*slot.borrow()).clone());
    if let Some(gen) = gen {
        return gen();
    }
    generate_uuidv7()
}

/// Generate a unique request identifier. It has the same uniqueness
/// guarantees as [`new_event_id`] but is not affected by the event-ID test
/// generator override.
pub fn new_request_id() -> String {
    generate_id("req")
}

pub fn set_id_generator(f: IdGenerator) {
    CUSTOM_ID_GEN.with(|slot| *slot.borrow_mut() = Some(SharedIdGenerator::from(f)));
}

pub fn reset_id_generator() {
    CUSTOM_ID_GEN.with(|slot| *slot.borrow_mut() = None);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal::clock::{freeze_at, lock_for_test, unfreeze};
    use std::collections::HashSet;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn is_uuidv7(s: &str) -> bool {
        let bytes = s.as_bytes();
        if bytes.len() != 36 {
            return false;
        }
        for (i, &b) in bytes.iter().enumerate() {
            match i {
                8 | 13 | 18 | 23 => {
                    if b != b'-' {
                        return false;
                    }
                }
                14 => {
                    if b != b'7' {
                        return false;
                    }
                }
                19 => {
                    if !matches!(b, b'8' | b'9' | b'a' | b'b') {
                        return false;
                    }
                }
                _ => {
                    if !matches!(b, b'0'..=b'9' | b'a'..=b'f') {
                        return false;
                    }
                }
            }
        }
        true
    }

    #[test]
    fn panicking_generator_does_not_permanently_poison_id_generator() {
        // A panicking generator is invoked after the slot borrow is released,
        // so it cannot leave the slot in a poisoned/partially-mutated state.
        set_id_generator(Box::new(|| panic!("generator exploded")));
        assert!(catch_unwind(AssertUnwindSafe(new_event_id)).is_err());

        // A panicking generator must not cascade into later calls.
        set_id_generator(Box::new(|| "evt_recovered".to_string()));
        assert_eq!(new_event_id(), "evt_recovered");

        // A second panic must be recoverable too, and reset remains usable.
        set_id_generator(Box::new(|| panic!("generator exploded again")));
        assert!(catch_unwind(AssertUnwindSafe(new_event_id)).is_err());
        reset_id_generator();
        assert!(is_uuidv7(&new_event_id()));

        // Leave the shared generator slot clean for other tests.
        reset_id_generator();
    }

    #[test]
    fn default_event_ids_are_unique_and_monotonic_within_the_same_millisecond() {
        let _clock_guard = lock_for_test();
        reset_id_generator();
        freeze_at(1_700_000_000_000);

        let ids: Vec<String> = (0..1_000).map(|_| new_event_id()).collect();

        unfreeze();

        let unique: HashSet<&String> = ids.iter().collect();
        assert_eq!(
            unique.len(),
            ids.len(),
            "default event IDs must not collide"
        );
        assert!(
            ids.iter().all(|id| is_uuidv7(id)),
            "default event IDs must be RFC 9562 UUIDv7 strings"
        );
        for pair in ids.windows(2) {
            assert!(
                pair[1] > pair[0],
                "UUIDv7 IDs must be strictly monotonic: {} <= {}",
                pair[1],
                pair[0]
            );
        }
    }
}
