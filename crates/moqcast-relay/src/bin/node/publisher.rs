use super::RelayState;
use moqcast_core::Namespace;

pub(super) async fn try_acquire_publisher(state: &RelayState, namespace: &Namespace) -> bool {
    state
        .active_publisher_namespaces
        .lock()
        .await
        .insert(namespace.as_moq_path())
}

pub(super) async fn release_publisher(state: &RelayState, namespace: &Namespace) {
    state
        .active_publisher_namespaces
        .lock()
        .await
        .remove(&namespace.as_moq_path());
}
