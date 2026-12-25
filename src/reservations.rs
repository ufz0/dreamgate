use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// The requests a key has that the usage rows cannot show yet, held against its limits. The limits are counted
// in the rows, but a row is written when a request ends, so requests sent at the same moment all read the same
// rows and all passed: twenty at once on a key limited to two a minute were twenty admitted. A request is
// therefore checked and held here in one step, under one lock, against what the rows said plus what they could
// not say: the requests still running, those whose row was written after the rows were read, and those that
// reached a connection and ended without a row. Which rows a reading saw is known by id: each limit is read
// together with the highest row id at that moment, in one statement, and a row's id is given in the order rows
// are written, so a request whose row has a higher id was not in that reading. Each counts once for the
// per-minute limit, and with its estimated input for the key's token caps; its output is not known until it has
// been generated, so it cannot be held in advance, and an account's daily limit, which counts output only,
// holds nothing while a request runs. Ids are reused when the newest rows go with a deleted account, so a request
// recorded under such an id while a check is reading would be taken as counted; that takes an account deleted in
// the middle of one check, and is not guarded against.
//
// It lives in the process, like the slots of `limits`, and a restart empties it. The rows are what the limits
// are counted from, so a restart forgets only what it ended anyway, and a limit set while requests are running
// counts them once their rows are written.
#[derive(Default)]
pub struct Reservations {
    // A plain mutex: a check is a few map lookups and nothing awaits while it is held.
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    next: u64,
    // Every request held against a key, for its per-minute limit and its caps. An account's daily limit counts
    // output only, which is not known while a request runs, so no request is held against it.
    keys: HashMap<i64, HashMap<u64, Held>>,
}

struct Held {
    tokens: i64,
    stage: Stage,
}

#[derive(Clone, Copy)]
enum Stage {
    // Admitted, and its row not written yet.
    Running,
    // Its row was written, with this id, at this moment. From then on it is in the rows, except for a check
    // whose reading was taken before the row landed, which still counts it here.
    Recorded { id: i64, at: Instant },
    // It reached a connection and ended at this moment without a row, because its client left while it waited
    // for a single answer. No row will ever show it, so it is counted here against the per-minute limit for the
    // minute after; the caps are sums of the rows, and it is not in them.
    Unrecorded(Instant),
}

// A recorded request is kept this long for the checks that read the rows before its row was written. A check
// whose rows were read longer ago than this may need one that is already gone, so it is not decided on those
// rows at all (`Refusal::Stale`).
const RECORDED_KEPT: Duration = Duration::from_secs(10);
const MINUTE: Duration = Duration::from_secs(60);

// What a request is checked against: its key's and its account's limits, each with what the rows said had been
// used and the highest row id that reading saw, and when the first of the readings was taken.
pub struct Ask {
    pub key_id: i64,
    pub prompt_tokens: i64,
    pub read_at: Instant,
    pub rpm: Option<Reading>,
    pub key_cap: Option<Reading>,
    // The key's own budgets for the current day and the current month, in UTC.
    pub key_day_cap: Option<Reading>,
    pub key_month_cap: Option<Reading>,
    pub day_cap: Option<Reading>,
}

// Which token limit a figure is about: the key's cap over its life, its day, its month, or its account's day.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Window {
    Key,
    KeyDay,
    KeyMonth,
    AccountDay,
}

impl Window {
    pub fn label(self) -> &'static str {
        match self {
            Window::Key => "key",
            Window::KeyDay => "key-day",
            Window::KeyMonth => "key-month",
            Window::AccountDay => "account-day",
        }
    }
}

// What was left of a limit when the request was admitted, before it: of the token limit with the least left,
// and of the requests in the minute. Requests still running count by their estimated input, as they do for the
// key's limits; the account's daily limit counts output only, which is not known while a request runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Left {
    pub tokens: Option<(Window, i64, i64)>,
    pub requests: Option<(i64, i64)>,
}

#[derive(Clone, Copy)]
pub struct Reading {
    pub limit: i64,
    pub used: i64,
    pub seen: i64,
}

// Why a request was not admitted, with what the answer has to say. `in_flight` is the estimated input of
// requests the rows did not show that counted toward the cap, which the answer names as an estimate. The
// account's daily limit counts output only and holds nothing in flight, so its refusal carries no estimate.
#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    RateLimit { limit: i64 },
    KeyCap { cap: i64, in_flight: i64 },
    KeyDayCap { cap: i64, in_flight: i64 },
    KeyMonthCap { cap: i64, in_flight: i64 },
    DayCap { cap: i64 },
    // The rows were read too long ago for what they missed to still be known.
    Stale,
}

impl Reservations {
    pub fn reserve(self: &Arc<Self>, ask: Ask) -> Result<Reservation, Refusal> {
        // A key with no limit and an account with no daily limit have nothing to be held against, so they do
        // not take the lock at all.
        let key_limited = ask.rpm.is_some()
            || ask.key_cap.is_some()
            || ask.key_day_cap.is_some()
            || ask.key_month_cap.is_some();
        if !key_limited && ask.day_cap.is_none() {
            return Ok(Reservation::inert());
        }
        let mut inner = self.inner.lock().expect("reservations");
        // Read under the lock, so no other check can prune between this one's reading of the clock and its use
        // of what is held.
        let now = Instant::now();
        if now.duration_since(ask.read_at) >= RECORDED_KEPT {
            return Err(Refusal::Stale);
        }
        inner.prune(now);

        let key = inner.keys.get(&ask.key_id);
        let mut left = Left {
            tokens: None,
            requests: None,
        };
        if let Some(rpm) = ask.rpm {
            let unseen = key.map_or(0, |held| {
                held.values()
                    .filter(|h| unseen_by(h.stage, rpm.seen, now, true))
                    .count()
            }) as i64;
            let used = rpm.used.saturating_add(unseen);
            if used >= rpm.limit {
                return Err(Refusal::RateLimit { limit: rpm.limit });
            }
            left.requests = Some((rpm.limit, rpm.limit - used));
        }
        let caps = [
            (ask.key_cap, Window::Key, key),
            (ask.key_day_cap, Window::KeyDay, key),
            (ask.key_month_cap, Window::KeyMonth, key),
            // No requests are held against an account's daily limit, so there is nothing to add to what the
            // rows said.
            (ask.day_cap, Window::AccountDay, None),
        ];
        for (cap, window, held) in caps {
            let Some(cap) = cap else { continue };
            let in_flight = held_tokens(held, cap.seen, now);
            let used = cap.used.saturating_add(in_flight);
            if used >= cap.limit {
                let (cap, in_flight) = (cap.limit, in_flight);
                return Err(match window {
                    Window::Key => Refusal::KeyCap { cap, in_flight },
                    Window::KeyDay => Refusal::KeyDayCap { cap, in_flight },
                    Window::KeyMonth => Refusal::KeyMonthCap { cap, in_flight },
                    Window::AccountDay => Refusal::DayCap { cap },
                });
            }
            let remaining = cap.limit - used;
            if left.tokens.is_none_or(|(_, _, least)| remaining < least) {
                left.tokens = Some((window, cap.limit, remaining));
            }
        }

        inner.next += 1;
        let id = inner.next;
        let prompt = ask.prompt_tokens.max(0);
        if key_limited {
            inner.keys.entry(ask.key_id).or_default().insert(
                id,
                Held {
                    tokens: prompt,
                    stage: Stage::Running,
                },
            );
        }
        Ok(Reservation {
            reservations: Some(self.clone()),
            id,
            key_id: ask.key_id,
            per_minute: ask.rpm.is_some(),
            sent: false,
            settled: false,
            left,
        })
    }
}

impl Inner {
    fn prune(&mut self, now: Instant) {
        self.keys.retain(|_, held| {
            held.retain(|_, h| match h.stage {
                Stage::Running => true,
                Stage::Recorded { at, .. } => now.duration_since(at) < RECORDED_KEPT,
                Stage::Unrecorded(at) => now.duration_since(at) < MINUTE,
            });
            !held.is_empty()
        });
    }
}

// Whether a held request is one the reading could not show: still running, recorded with a row the reading
// did not reach, or, for the per-minute limit alone, ended without a row in the last minute. A request whose
// row has been committed but whose id has not reached its hold yet — the time it takes the database's answer to
// come back to the task that wrote it — is counted both ways meanwhile, which can only refuse, never let one more
// through.
fn unseen_by(stage: Stage, seen: i64, now: Instant, per_minute: bool) -> bool {
    match stage {
        Stage::Running => true,
        Stage::Recorded { id, .. } => id > seen,
        Stage::Unrecorded(at) => per_minute && now.duration_since(at) < MINUTE,
    }
}

fn held_tokens(entries: Option<&HashMap<u64, Held>>, seen: i64, now: Instant) -> i64 {
    entries.map_or(0, |entries| {
        entries
            .values()
            .filter(|h| unseen_by(h.stage, seen, now, false))
            .fold(0i64, |sum, h| sum.saturating_add(h.tokens))
    })
}

// One request's hold. It is settled once the request's row is written. A request that ends without a row gives
// back what it held when it is dropped, its place in the minute included, when it was turned away before it
// reached a connection; one that reached a connection keeps its place in the minute, because the upstream was
// asked whether or not a row says so.
pub struct Reservation {
    // None for a request with no limit to be held against.
    reservations: Option<Arc<Reservations>>,
    id: u64,
    key_id: i64,
    // Whether the key has a per-minute limit, the only one a request that ends without a row still counts for.
    per_minute: bool,
    sent: bool,
    settled: bool,
    left: Left,
}

impl Reservation {
    fn inert() -> Reservation {
        Reservation {
            reservations: None,
            id: 0,
            key_id: 0,
            per_minute: false,
            sent: false,
            settled: true,
            left: Left {
                tokens: None,
                requests: None,
            },
        }
    }

    pub fn left(&self) -> Left {
        self.left
    }

    // The request is about to be sent to a connection.
    pub fn sent(&mut self) {
        self.sent = true;
    }

    // The request's row was written with this id.
    pub fn settle(&mut self, row: i64) {
        if self.settled {
            return;
        }
        self.settled = true;
        let Some(reservations) = &self.reservations else {
            return;
        };
        let stage = Stage::Recorded {
            id: row,
            at: Instant::now(),
        };
        let mut inner = reservations.inner.lock().expect("reservations");
        if let Some(held) = inner.keys.get_mut(&self.key_id)
            && let Some(h) = held.get_mut(&self.id)
        {
            h.stage = stage;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let Some(reservations) = &self.reservations else {
            return;
        };
        let mut inner = reservations.inner.lock().expect("reservations");
        // A request that reached a connection and has no row keeps its place in the minute; nothing else it
        // held is counted any longer.
        let unrecorded = self.sent && self.per_minute;
        if let Some(held) = inner.keys.get_mut(&self.key_id) {
            if unrecorded {
                if let Some(h) = held.get_mut(&self.id) {
                    h.stage = Stage::Unrecorded(Instant::now());
                }
            } else {
                held.remove(&self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reading(limit: i64, used: i64, seen: i64) -> Option<Reading> {
        Some(Reading { limit, used, seen })
    }

    fn ask(rpm: Option<Reading>, key_cap: Option<Reading>) -> Ask {
        Ask {
            key_id: 1,
            prompt_tokens: 5,
            read_at: Instant::now(),
            rpm,
            key_cap,
            key_day_cap: None,
            key_month_cap: None,
            day_cap: None,
        }
    }

    // A key's day and month hold the requests running against them as its whole-life cap does, and what is left
    // is told of the token limit with the least left.
    #[test]
    fn a_keys_day_and_month_hold_what_is_running_and_the_least_left_is_told() {
        let reservations = Arc::new(Reservations::default());
        let windows = |day: Option<Reading>, month: Option<Reading>| Ask {
            key_day_cap: day,
            key_month_cap: month,
            ..ask(None, None)
        };
        let first = reservations
            .reserve(windows(reading(12, 0, 1), reading(100, 40, 1)))
            .unwrap();
        assert_eq!(first.left().tokens, Some((Window::KeyDay, 12, 12)));
        let second = reservations
            .reserve(windows(reading(12, 0, 1), reading(100, 40, 1)))
            .unwrap();
        assert_eq!(second.left().tokens, Some((Window::KeyDay, 12, 7)));
        let third = reservations
            .reserve(windows(reading(12, 0, 1), None))
            .unwrap();
        assert_eq!(third.left().tokens, Some((Window::KeyDay, 12, 2)));
        assert_eq!(
            reservations.reserve(windows(reading(12, 0, 1), None)).err(),
            Some(Refusal::KeyDayCap {
                cap: 12,
                in_flight: 15
            })
        );
        assert_eq!(
            reservations
                .reserve(windows(None, reading(50, 40, 1)))
                .err(),
            Some(Refusal::KeyMonthCap {
                cap: 50,
                in_flight: 15
            })
        );
    }

    // The rows a restart leaves behind add to what is running, rather than standing in for it.
    #[test]
    fn rows_from_before_a_restart_add_to_the_requests_running() {
        let reservations = Arc::new(Reservations::default());
        let first = reservations.reserve(ask(reading(2, 1, 1), None));
        assert!(first.is_ok());
        assert_eq!(
            reservations.reserve(ask(reading(2, 1, 1), None)).err(),
            Some(Refusal::RateLimit { limit: 2 })
        );
    }

    // A recorded request is counted by a reading that did not reach its row, and not by one that did, because
    // that one already counted it in the rows.
    #[test]
    fn a_recorded_request_is_counted_only_by_readings_that_did_not_reach_its_row() {
        let reservations = Arc::new(Reservations::default());
        let mut held = reservations
            .reserve(ask(reading(10, 0, 0), reading(100, 0, 0)))
            .unwrap();
        held.settle(7);
        assert_eq!(
            reservations
                .reserve(ask(reading(2, 1, 6), reading(6, 1, 6)))
                .err(),
            Some(Refusal::RateLimit { limit: 2 })
        );
        assert_eq!(
            reservations.reserve(ask(None, reading(6, 1, 6))).err(),
            Some(Refusal::KeyCap {
                cap: 6,
                in_flight: 5
            })
        );
        let reached = reservations
            .reserve(ask(reading(2, 1, 7), reading(6, 1, 7)))
            .unwrap();
        drop(reached);
    }

    // A request turned away before it reached a connection gives its place back; one that reached a connection
    // keeps its place in the minute without a row, but adds nothing to a cap, which is a sum of the rows.
    #[test]
    fn a_request_that_reached_a_connection_keeps_its_place_in_the_minute() {
        let reservations = Arc::new(Reservations::default());
        let limits = || ask(reading(1, 0, 0), reading(6, 0, 0));
        drop(reservations.reserve(limits()).unwrap());
        let mut sent = reservations.reserve(limits()).unwrap();
        sent.sent();
        drop(sent);
        assert_eq!(
            reservations.reserve(limits()).err(),
            Some(Refusal::RateLimit { limit: 1 })
        );
        assert!(
            reservations.reserve(ask(None, reading(6, 0, 0))).is_ok(),
            "a request without a row was counted toward the cap"
        );
    }

    // Rows read too long ago may need a hold that is already gone.
    #[test]
    fn rows_read_too_long_ago_are_not_decided_on() {
        let reservations = Arc::new(Reservations::default());
        let mut stale = ask(reading(5, 0, 0), None);
        stale.read_at = Instant::now() - RECORDED_KEPT;
        assert_eq!(reservations.reserve(stale).err(), Some(Refusal::Stale));
    }

    // A key and an account with no limit hold nothing.
    #[test]
    fn a_request_with_no_limit_holds_nothing() {
        let reservations = Arc::new(Reservations::default());
        let held = reservations.reserve(ask(None, None)).unwrap();
        assert!(reservations.inner.lock().unwrap().keys.is_empty());
        drop(held);
    }

    // An account's daily limit counts output only, which is not known while a request runs, so a request in
    // flight is held against no limit but the key's: what the rows already said is all the limit counts.
    #[test]
    fn an_accounts_daily_limit_counts_only_what_the_rows_said() {
        let reservations = Arc::new(Reservations::default());
        let day = |used| Ask {
            day_cap: reading(10, used, 0),
            ..ask(None, None)
        };
        // A request admitted against the limit holds nothing: the key has no limits and the account's holds no
        // one while it runs.
        let held = reservations.reserve(day(0)).unwrap();
        assert!(reservations.inner.lock().unwrap().keys.is_empty());
        // What the rows said decides, and what is left is told.
        assert_eq!(
            reservations.reserve(day(10)).err(),
            Some(Refusal::DayCap { cap: 10 })
        );
        assert_eq!(
            reservations.reserve(day(3)).unwrap().left().tokens,
            Some((Window::AccountDay, 10, 7))
        );
        drop(held);
    }
}
