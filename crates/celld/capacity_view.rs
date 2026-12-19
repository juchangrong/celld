//! A node's own copy of the shared fleet sample, for placements.
//!
//! When a node is at its residency cap, every cold cell asks the shared fleet
//! sample where it can go. When that sample is stale, each of them tries to
//! claim its refresh. On TOS the claims of one node's burst conflicted with one
//! another, and the store answered them with 429 ("too many concurrency update
//! cas conflict"). Each failed read held the node's residents, and its waiter
//! expired with `CapacityExhausted` (w0-world, 2026-12-18).
//!
//! `CapacityViewCache` decides what one placement read does:
//!
//! - It reuses the last view while that view's sample is younger than one
//!   interval. The bucket would answer the same sample until then, because a
//!   refresh starts only once the sample is older than that.
//! - After a failed read it backs off with jitter.
//! - Until the backoff ends, it answers with the last view while that view is
//!   younger than `previous_intervals` intervals, which is the age a reader
//!   already accepts from a refresh in flight.
//!
//! The caller holds the cache behind one async lock across the read, so a node
//! has at most one placement read in flight, and the readers behind it take its
//! answer. The balancing tick does not go through this cache: the format gate
//! must not open on a view older than one interval.

/// What a placement read does at a given instant.
#[derive(Debug, PartialEq, Eq)]
pub enum Plan<T> {
    /// Answer with this view, taken at the instant given, without a read.
    Reuse(u64, T),
    /// Read the shared sample.
    Read,
    /// A failed read is backing off. Answer with the view, if one is still
    /// young enough, or report the sample unavailable.
    BackOff(Option<(u64, T)>),
}

#[derive(Debug)]
pub struct CapacityViewCache<T> {
    /// The newest view read, with the instant its sample was taken.
    last: Option<(u64, T)>,
    /// Consecutive failed reads.
    failures: u32,
    /// No read before this instant.
    retry_at_ms: u64,
}

impl<T> Default for CapacityViewCache<T> {
    fn default() -> Self {
        Self {
            last: None,
            failures: 0,
            retry_at_ms: 0,
        }
    }
}

/// The first retry after a failed read waits this share of an interval, and
/// each later one twice as long, up to one interval.
const FIRST_BACKOFF_DIVISOR: u64 = 10;
const MIN_BACKOFF_MS: u64 = 100;

impl<T: Clone> CapacityViewCache<T> {
    pub fn plan(&self, now_ms: u64, sample_ms: u64, previous_intervals: u64) -> Plan<T> {
        if let Some((view_ms, view)) = &self.last {
            if now_ms.saturating_sub(*view_ms) < sample_ms {
                return Plan::Reuse(*view_ms, view.clone());
            }
        }
        if now_ms < self.retry_at_ms {
            return Plan::BackOff(self.fallback(now_ms, sample_ms, previous_intervals));
        }
        Plan::Read
    }

    /// Records a view read. A view older than the one held does not replace it.
    pub fn succeeded(&mut self, view_ms: u64, view: T) {
        if self.last.as_ref().is_none_or(|(held, _)| view_ms >= *held) {
            self.last = Some((view_ms, view));
        }
        self.failures = 0;
        self.retry_at_ms = 0;
    }

    /// Records a failed read at `now_ms` and returns the instant the next read
    /// may start. `jitter` is uniform in `[0, 1)`. It spreads the wait over half
    /// to one and a half times the backoff, so that nodes that failed together
    /// do not retry together.
    pub fn failed(&mut self, now_ms: u64, sample_ms: u64, jitter: f64) -> u64 {
        self.failures = self.failures.saturating_add(1);
        let first = (sample_ms / FIRST_BACKOFF_DIVISOR).max(MIN_BACKOFF_MS);
        let doublings = (self.failures - 1).min(16);
        let backoff = first
            .saturating_mul(1u64 << doublings)
            .min(sample_ms.max(MIN_BACKOFF_MS));
        let factor = 0.5 + jitter.clamp(0.0, 1.0);
        self.retry_at_ms = now_ms.saturating_add((backoff as f64 * factor) as u64);
        self.retry_at_ms
    }

    /// The last view, while its sample is younger than `previous_intervals`
    /// intervals.
    pub fn fallback(&self, now_ms: u64, sample_ms: u64, previous_intervals: u64) -> Option<(u64, T)> {
        self.last
            .as_ref()
            .filter(|(view_ms, _)| {
                now_ms.saturating_sub(*view_ms) < previous_intervals.saturating_mul(sample_ms)
            })
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_MS: u64 = 5_000;
    const PREVIOUS: u64 = 3;

    #[test]
    fn reads_first_then_reuses_a_view_younger_than_one_interval() {
        let mut cache = CapacityViewCache::<&str>::default();
        assert_eq!(cache.plan(10_000, SAMPLE_MS, PREVIOUS), Plan::Read);
        cache.succeeded(9_000, "peers");
        assert_eq!(cache.plan(13_999, SAMPLE_MS, PREVIOUS), Plan::Reuse(9_000, "peers"));
        assert_eq!(cache.plan(14_000, SAMPLE_MS, PREVIOUS), Plan::Read);
    }

    #[test]
    fn a_failed_read_backs_off_and_answers_with_a_young_enough_view() {
        let mut cache = CapacityViewCache::<&str>::default();
        cache.succeeded(10_000, "peers");
        let retry_at = cache.failed(16_000, SAMPLE_MS, 0.5);
        assert_eq!(retry_at, 16_500, "a tenth of an interval, jitter at its midpoint");
        assert_eq!(
            cache.plan(16_100, SAMPLE_MS, PREVIOUS),
            Plan::BackOff(Some((10_000, "peers")))
        );
        assert_eq!(cache.plan(16_500, SAMPLE_MS, PREVIOUS), Plan::Read);
        // Three intervals after its sample, the view is no answer
        cache.failed(25_000, SAMPLE_MS, 0.5);
        assert_eq!(cache.plan(25_500, SAMPLE_MS, PREVIOUS), Plan::BackOff(None));
        assert_eq!(cache.fallback(24_999, SAMPLE_MS, PREVIOUS), Some((10_000, "peers")));
        assert_eq!(cache.fallback(25_000, SAMPLE_MS, PREVIOUS), None);
    }

    #[test]
    fn the_backoff_doubles_up_to_one_interval_and_jitter_spreads_it() {
        let mut cache = CapacityViewCache::<()>::default();
        let waits: Vec<u64> = (0..6).map(|_| cache.failed(0, SAMPLE_MS, 0.5)).collect();
        assert_eq!(waits, vec![500, 1_000, 2_000, 4_000, 5_000, 5_000]);
        let mut low = CapacityViewCache::<()>::default();
        assert_eq!(low.failed(0, SAMPLE_MS, 0.0), 250);
        let mut high = CapacityViewCache::<()>::default();
        assert_eq!(high.failed(0, SAMPLE_MS, 0.999_999), 749);
        let mut short = CapacityViewCache::<()>::default();
        assert_eq!(short.failed(0, 200, 0.5), MIN_BACKOFF_MS);
    }

    #[test]
    fn a_success_clears_the_backoff_and_an_older_view_does_not_replace_a_newer_one() {
        let mut cache = CapacityViewCache::<&str>::default();
        cache.failed(0, SAMPLE_MS, 0.5);
        cache.failed(0, SAMPLE_MS, 0.5);
        cache.succeeded(20_000, "new");
        assert_eq!(cache.failed(30_000, SAMPLE_MS, 0.5), 30_500, "the backoff starts over");
        cache.succeeded(19_000, "old");
        assert_eq!(cache.fallback(21_000, SAMPLE_MS, PREVIOUS), Some((20_000, "new")));
    }
}
