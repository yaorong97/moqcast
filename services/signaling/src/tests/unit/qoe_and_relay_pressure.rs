use crate::adaptation::qoe_controller::{QoeController, QoePressure};
use crate::tests::room;

#[test]
fn relay_pressure_requires_two_consecutive_bad_windows() {
    for pressure in [QoePressure::Congested, QoePressure::Severe] {
        let mut controller = QoeController::default();
        assert!(controller
            .observe_relay_pressure(
                room("live_123"),
                "publisher-1".to_string(),
                "camera/main/video".to_string(),
                pressure,
            )
            .is_none());
        let suggestion = controller
            .observe_relay_pressure(
                room("live_123"),
                "publisher-1".to_string(),
                "camera/main/video".to_string(),
                pressure,
            )
            .expect("second consecutive Relay pressure window triggers");
        assert_eq!(
            suggestion.target_state,
            match pressure {
                QoePressure::Severe => moqcast_core::MediaCongestionState::Severe,
                QoePressure::Congested => moqcast_core::MediaCongestionState::Congested,
                QoePressure::Normal => unreachable!(),
            }
        );
    }
}

#[test]
fn healthy_relay_window_resets_consecutive_pressure() {
    let mut controller = QoeController::default();
    for pressure in [
        QoePressure::Congested,
        QoePressure::Normal,
        QoePressure::Congested,
    ] {
        assert!(controller
            .observe_relay_pressure(
                room("live_123"),
                "publisher-1".to_string(),
                "camera/main/video".to_string(),
                pressure,
            )
            .is_none());
    }
}
