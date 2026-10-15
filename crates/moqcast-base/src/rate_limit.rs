//! A bounded token bucket with no per-client allocation or background task.
use std::time::Instant;

#[derive(Debug)]
pub struct TokenBucket {
    capacity: f64,
    per_second: f64,
    tokens: f64,
    updated: Instant,
}

impl TokenBucket {
    pub fn new(capacity: u32, per_second: u32) -> Self {
        Self {
            capacity: capacity.into(),
            per_second: per_second.into(),
            tokens: capacity.into(),
            updated: Instant::now(),
        }
    }

    pub fn take(&mut self, amount: usize, now: Instant) -> bool {
        self.tokens = (self.tokens
            + now.saturating_duration_since(self.updated).as_secs_f64() * self.per_second)
            .min(self.capacity);
        self.updated = now.max(self.updated);
        if amount as f64 > self.tokens {
            return false;
        }
        self.tokens -= amount as f64;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn bursts_are_bounded_and_refill_does_not_accumulate_past_capacity() {
        let mut bucket = TokenBucket::new(4, 2);
        let now = Instant::now();
        assert!(bucket.take(4, now));
        assert!(!bucket.take(1, now));
        assert!(bucket.take(1, now + Duration::from_millis(500)));
        assert!(!bucket.take(1, now + Duration::from_millis(500)));
        assert!(!bucket.take(5, now + Duration::from_secs(100)));
        assert!(bucket.take(4, now + Duration::from_secs(100)));
    }
}
