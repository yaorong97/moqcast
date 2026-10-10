#include "moqcast_android_ffi.h"

#include <cstddef>
#include <cstdint>

extern "C" {
const char* moqcast_android_sdk_version();
void* moqcast_android_publisher_create(const char* config_json, char** error_out);
int32_t moqcast_android_publisher_send_video(
    void* publisher, const uint8_t* payload, size_t payload_len,
    uint64_t timestamp_us, uint64_t duration_us, bool keyframe, char** error_out);
int32_t moqcast_android_publisher_send_audio(
    void* publisher, const uint8_t* payload, size_t payload_len,
    uint64_t timestamp_us, uint64_t duration_us, char** error_out);
uint32_t moqcast_android_publisher_media_rate_target_bps(const void* publisher);
void moqcast_android_publisher_set_video_bitrate_bps(void* publisher, uint32_t bitrate_bps);
void moqcast_android_publisher_finish(void* publisher);
void* moqcast_android_subscriber_create(const char* config_json, char** error_out);
struct AndroidMediaObject {
    uint32_t kind;
    uint8_t* payload;
    size_t payload_len;
    uint64_t timestamp_us;
    uint64_t duration_us;
    bool keyframe;
};
int32_t moqcast_android_subscriber_next(
    void* subscriber, AndroidMediaObject* output, char** error_out);
void moqcast_android_media_object_free(AndroidMediaObject* object);
int32_t moqcast_android_subscriber_request_keyframe(
    void* subscriber, const char* track, const char* reason, char** error_out);
// Shared next/keyframe/cancel may overlap. Finish requires all calls returned.
void moqcast_android_subscriber_cancel(const void* subscriber);
void moqcast_android_subscriber_finish(void* subscriber);
void moqcast_android_free_string(char* value);
}

static void set_error(JNIEnv* env, jobject error, const char* message) {
    if (!error || !message) return;
    jclass cls = env->GetObjectClass(error);
    jfieldID field = env->GetFieldID(cls, "message", "Ljava/lang/String;");
    if (!field) return;
    env->SetObjectField(error, field, env->NewStringUTF(message));
}

JNIEXPORT jstring JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSdkVersion(
    JNIEnv* env, jclass) {
    return env->NewStringUTF(moqcast_android_sdk_version());
}

JNIEXPORT jlong JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeCreate(
    JNIEnv* env, jclass, jstring config, jobject error) {
    if (!config) {
        set_error(env, error, "config is null");
        return 0;
    }
    const char* chars = env->GetStringUTFChars(config, nullptr);
    char* message = nullptr;
    void* publisher = moqcast_android_publisher_create(chars, &message);
    env->ReleaseStringUTFChars(config, chars);
    if (message) {
        set_error(env, error, message);
        moqcast_android_free_string(message);
    }
    return reinterpret_cast<jlong>(publisher);
}

JNIEXPORT jboolean JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSendVideo(
    JNIEnv* env, jobject, jlong handle, jbyteArray payload, jlong timestamp_us,
    jlong duration_us, jboolean keyframe, jobject error) {
    if (!handle || !payload) {
        set_error(env, error, "publisher or payload is null");
        return JNI_FALSE;
    }
    const jsize length = env->GetArrayLength(payload);
    jbyte* bytes = env->GetByteArrayElements(payload, nullptr);
    char* message = nullptr;
    const int32_t ok = moqcast_android_publisher_send_video(
        reinterpret_cast<void*>(handle), reinterpret_cast<const uint8_t*>(bytes),
        static_cast<size_t>(length), static_cast<uint64_t>(timestamp_us),
        static_cast<uint64_t>(duration_us), keyframe == JNI_TRUE, &message);
    env->ReleaseByteArrayElements(payload, bytes, JNI_ABORT);
    if (message) {
        set_error(env, error, message);
        moqcast_android_free_string(message);
    }
    return ok ? JNI_TRUE : JNI_FALSE;
}

JNIEXPORT jboolean JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSendAudio(
    JNIEnv* env, jobject, jlong handle, jbyteArray payload, jlong timestamp_us,
    jlong duration_us, jobject error) {
    if (!handle || !payload) { set_error(env, error, "publisher or payload is null"); return JNI_FALSE; }
    const jsize length = env->GetArrayLength(payload);
    jbyte* bytes = env->GetByteArrayElements(payload, nullptr);
    char* message = nullptr;
    const int32_t ok = moqcast_android_publisher_send_audio(
        reinterpret_cast<void*>(handle), reinterpret_cast<const uint8_t*>(bytes),
        static_cast<size_t>(length), static_cast<uint64_t>(timestamp_us),
        static_cast<uint64_t>(duration_us), &message);
    env->ReleaseByteArrayElements(payload, bytes, JNI_ABORT);
    if (message) { set_error(env, error, message); moqcast_android_free_string(message); }
    return ok ? JNI_TRUE : JNI_FALSE;
}

JNIEXPORT jint JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeMediaRateTargetBps(
    JNIEnv*, jobject, jlong handle) {
    if (!handle) return 0;
    return static_cast<jint>(moqcast_android_publisher_media_rate_target_bps(
        reinterpret_cast<const void*>(handle)));
}

JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSetAppliedVideoBitrateBps(
    JNIEnv*, jobject, jlong handle, jint bitrate_bps) {
    if (handle && bitrate_bps > 0) {
        moqcast_android_publisher_set_video_bitrate_bps(
            reinterpret_cast<void*>(handle), static_cast<uint32_t>(bitrate_bps));
    }
}

JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeFinish(
    JNIEnv*, jobject, jlong handle) {
    if (handle) moqcast_android_publisher_finish(reinterpret_cast<void*>(handle));
}

JNIEXPORT jlong JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeCreate(
    JNIEnv* env, jclass, jstring config, jobject error) {
    if (!config) { set_error(env, error, "config is null"); return 0; }
    const char* chars = env->GetStringUTFChars(config, nullptr);
    char* message = nullptr;
    void* subscriber = moqcast_android_subscriber_create(chars, &message);
    env->ReleaseStringUTFChars(config, chars);
    if (message) { set_error(env, error, message); moqcast_android_free_string(message); }
    return reinterpret_cast<jlong>(subscriber);
}

JNIEXPORT jint JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeNext(
    JNIEnv* env, jobject, jlong handle, jobject output, jobject error) {
    if (!handle || !output) { set_error(env, error, "subscriber or output is null"); return -1; }
    AndroidMediaObject media{};
    char* message = nullptr;
    const int32_t result = moqcast_android_subscriber_next(reinterpret_cast<void*>(handle), &media, &message);
    if (message) { set_error(env, error, message); moqcast_android_free_string(message); }
    if (result <= 0) return result;
    jclass cls = env->GetObjectClass(output);
    env->SetIntField(output, env->GetFieldID(cls, "kind", "I"), static_cast<jint>(media.kind));
    env->SetLongField(output, env->GetFieldID(cls, "timestampUs", "J"), static_cast<jlong>(media.timestamp_us));
    env->SetLongField(output, env->GetFieldID(cls, "durationUs", "J"), static_cast<jlong>(media.duration_us));
    env->SetBooleanField(output, env->GetFieldID(cls, "keyframe", "Z"), media.keyframe ? JNI_TRUE : JNI_FALSE);
    jbyteArray payload = env->NewByteArray(static_cast<jsize>(media.payload_len));
    env->SetByteArrayRegion(payload, 0, static_cast<jsize>(media.payload_len), reinterpret_cast<const jbyte*>(media.payload));
    env->SetObjectField(output, env->GetFieldID(cls, "payload", "[B"), payload);
    moqcast_android_media_object_free(&media);
    return result;
}

JNIEXPORT jboolean JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeRequestKeyframe(
    JNIEnv* env, jobject, jlong handle, jstring track, jstring reason, jobject error) {
    if (!handle || !track || !reason) { set_error(env, error, "subscriber, track or reason is null"); return JNI_FALSE; }
    const char* track_chars = env->GetStringUTFChars(track, nullptr);
    const char* reason_chars = env->GetStringUTFChars(reason, nullptr);
    char* message = nullptr;
    const int32_t ok = moqcast_android_subscriber_request_keyframe(reinterpret_cast<void*>(handle), track_chars, reason_chars, &message);
    env->ReleaseStringUTFChars(track, track_chars);
    env->ReleaseStringUTFChars(reason, reason_chars);
    if (message) { set_error(env, error, message); moqcast_android_free_string(message); }
    return ok ? JNI_TRUE : JNI_FALSE;
}

JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeFinish(
    JNIEnv*, jobject, jlong handle) {
    if (handle) moqcast_android_subscriber_finish(reinterpret_cast<void*>(handle));
}

JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeCancel(
    JNIEnv*, jobject, jlong handle) {
    if (handle) moqcast_android_subscriber_cancel(reinterpret_cast<const void*>(handle));
}
