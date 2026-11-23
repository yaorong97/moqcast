//! Exercise both CLI configuration schemas without requiring GStreamer.

use moqcast_cli::config::{enabled_audio, load_publish_config, load_watch_config, WatchConfig};
use std::path::Path;

#[test]
fn existing_example_configs_keep_their_values() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("config");
    let publish = load_publish_config(&root.join("publish.toml")).unwrap();
    assert_eq!(publish.session.signaling_url, "http://127.0.0.1:8080/");
    assert_eq!(publish.session.user_id, "linux_camera");
    assert!(!publish.session.insecure);
    assert_eq!(publish.video.source.factory, "v4l2src");
    assert_eq!(
        publish.video.source.properties["device"].as_str(),
        Some("/dev/video0")
    );
    assert_eq!(publish.video.encoding.codec, "h264");
    assert_eq!(publish.video.encoding.width, 1280);
    assert!(enabled_audio(&publish).unwrap().is_some());
    let camera = load_publish_config(&root.join("publish_rv1126b.toml")).unwrap();
    assert!(enabled_audio(&camera).unwrap().is_none());
    assert_eq!(
        camera.video.encoding.encoder_factory.as_deref(),
        Some("mpph264enc")
    );
    let watch = load_watch_config(&root.join("watch.toml")).unwrap();
    assert_eq!(
        watch.session.common.signaling_url,
        publish.session.signaling_url
    );
    assert_eq!(watch.session.common.tenant_id, publish.session.tenant_id);
    assert_eq!(watch.session.common.user_id, "linux_viewer");
    assert_eq!(watch.session.publisher_id, "web_abc123");
    assert!(!watch.session.common.insecure);
    assert_eq!(watch.video.sink.factory, "autovideosink");
    assert_eq!(watch.audio.unwrap().sink.factory, "autoaudiosink");
}

#[test]
fn macos_configs_use_native_devices_and_compatible_media_profiles() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("config");
    let publish = load_publish_config(&root.join("publish_macos.toml")).unwrap();
    let watch = load_watch_config(&root.join("watch_macos.toml")).unwrap();
    assert_eq!(publish.video.source.factory, "avfvideosrc");
    assert!(!publish.video.source.properties.contains_key("device"));
    let audio = enabled_audio(&publish).unwrap().unwrap();
    assert_eq!(audio.source.as_ref().unwrap().factory, "osxaudiosrc");
    assert_eq!(
        publish.video.encoding.encoder_factory.as_deref(),
        Some("x264enc")
    );
    assert_eq!(publish.video.encoding.codec, watch.video.codec);
    assert_eq!(publish.video.track, watch.video.track);
    assert_eq!(audio.track, watch.audio.as_ref().unwrap().track);
    assert_eq!(watch.audio.unwrap().sink.factory, "osxaudiosink");
}

#[test]
fn flattened_watch_session_preserves_required_fields_and_defaults() {
    let minimal = r#"
[session]
signaling_url = "http://localhost:8080/"
tenant_id = "demo"
room_id = "room"
user_id = "viewer"
publisher_id = "publisher"
[video]
"#;
    let watch: WatchConfig = toml::from_str(minimal).unwrap();
    assert_eq!(watch.session.common.room_id, "room");
    assert!(!watch.session.common.insecure);
    assert_eq!(watch.video.track, "camera/main/video");
    assert_eq!(watch.video.codec, "h264");
    assert!(watch.video.enabled);
    assert!(watch.audio.is_none());
    let insecure = minimal.replace("publisher_id =", "insecure = true\npublisher_id =");
    let watch: WatchConfig = toml::from_str(&insecure).unwrap();
    assert!(watch.session.common.insecure);
    assert!(
        toml::from_str::<WatchConfig>(&minimal.replace("publisher_id = \"publisher\"", ""))
            .is_err()
    );
    assert!(toml::from_str::<WatchConfig>(&minimal.replace("room_id = \"room\"", "")).is_err());
}
