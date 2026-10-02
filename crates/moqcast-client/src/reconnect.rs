//! Bounded retry delays shared by native platform shells.

use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeReconnectPolicy {
    pub initial_delay: Duration,
    pub max_delay: Duration,
}

impl Default for NativeReconnectPolicy {
    fn default() -> Self {
        Self {
            // Match the Web demo's first reconnect attempt.
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl NativeReconnectPolicy {
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let multiplier = 1_u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX);
        self.initial_delay
            .checked_mul(multiplier)
            .unwrap_or(self.max_delay)
            .min(self.max_delay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconnect_policy_starts_with_web_interval_and_caps_growth() {
        let policy = NativeReconnectPolicy::default();
        assert_eq!(policy.delay_for_attempt(0), Duration::from_secs(1));
        assert_eq!(policy.delay_for_attempt(1), Duration::from_secs(2));
        assert_eq!(policy.delay_for_attempt(20), Duration::from_secs(10));
    }
}
