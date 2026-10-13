package com.moqcast.sdk

/** Kotlin facade over the shared Rust moqcast-client implementation. */
class MoqCastAndroidPublisher private constructor(private var handle: Long) : AutoCloseable {
    companion object {
        init { System.loadLibrary("moqcast_android_jni") }

        @JvmStatic
        fun sdkVersion(): String = nativeSdkVersion()

        @JvmStatic
        @Throws(MoqCastException::class)
        fun connect(config: PublisherConfig): MoqCastAndroidPublisher {
            val error = NativeError()
            val handle = nativeCreate(config.toJson(), error)
            if (handle == 0L) throw MoqCastException(error.message ?: "failed to create publisher")
            return MoqCastAndroidPublisher(handle)
        }

        @JvmStatic private external fun nativeSdkVersion(): String
        @JvmStatic private external fun nativeCreate(configJson: String, error: NativeError): Long
    }

    /**
     * [timestampUs] is the capture time in [MediaClock] microseconds
     * (`CLOCK_MONOTONIC`). Audio and video must share this clock: native maps
     * both onto the wall clock with one publisher-wide anchor.
     */
    @Synchronized
    @Throws(MoqCastException::class)
    fun sendVideo(payload: ByteArray, timestampUs: Long, durationUs: Long, keyframe: Boolean) {
        check(handle != 0L) { "publisher is closed" }
        val error = NativeError()
        if (!nativeSendVideo(handle, payload, timestampUs, durationUs, keyframe, error)) {
            throw MoqCastException(error.message ?: "failed to send video")
        }
    }

    /** [timestampUs] uses the same [MediaClock] base as [sendVideo]. */
    @Synchronized
    @Throws(MoqCastException::class)
    fun sendAudio(payload: ByteArray, timestampUs: Long, durationUs: Long) {
        check(handle != 0L) { "publisher is closed" }
        val error = NativeError()
        if (!nativeSendAudio(handle, payload, timestampUs, durationUs, error)) {
            throw MoqCastException(error.message ?: "failed to send audio")
        }
    }

    /** Latest shared SDK bitrate recommendation; null before media is sent. */
    @Synchronized
    fun mediaRateTargetBps(): Int? {
        check(handle != 0L) { "publisher is closed" }
        return nativeMediaRateTargetBps(handle).takeIf { it > 0 }
    }

    /** Report the bitrate actually applied to MediaCodec after an adaptation. */
    @Synchronized
    fun reportAppliedVideoBitrateBps(bitrateBps: Int) {
        check(handle != 0L) { "publisher is closed" }
        require(bitrateBps > 0) { "bitrateBps must be greater than zero" }
        nativeSetAppliedVideoBitrateBps(handle, bitrateBps)
    }

    @Synchronized
    override fun close() {
        if (handle != 0L) {
            nativeFinish(handle)
            handle = 0L
        }
    }

    private external fun nativeSendVideo(handle: Long, payload: ByteArray, timestampUs: Long, durationUs: Long, keyframe: Boolean, error: NativeError): Boolean
    private external fun nativeSendAudio(handle: Long, payload: ByteArray, timestampUs: Long, durationUs: Long, error: NativeError): Boolean
    private external fun nativeMediaRateTargetBps(handle: Long): Int
    private external fun nativeSetAppliedVideoBitrateBps(handle: Long, bitrateBps: Int)
    private external fun nativeFinish(handle: Long)
}

data class PublisherConfig(
    val signalingUrl: String,
    val tenantId: String,
    val roomId: String,
    val userId: String,
    val track: String = "camera/main/video",
    val codec: String = "h264",
    val width: Int = 1280,
    val height: Int = 720,
    val fps: Int = 30,
    val bitrateBps: Int = 2_000_000,
    val insecure: Boolean = false,
    val audioTrack: String? = null,
    val audioSampleRate: Int = 48_000,
    val audioChannels: Int = 2,
    val audioBitrateBps: Int = 64_000,
) {
    fun toJson(): String = """
        {"signaling_url":"${signalingUrl.jsonEscape()}","tenant_id":"${tenantId.jsonEscape()}","room_id":"${roomId.jsonEscape()}","user_id":"${userId.jsonEscape()}","track":"${track.jsonEscape()}","codec":"${codec.jsonEscape()}","width":$width,"height":$height,"fps":$fps,"bitrate_bps":$bitrateBps,"insecure":$insecure,"audio_track":${audioTrack?.let { "\"${it.jsonEscape()}\"" } ?: "null"},"audio_sample_rate":$audioSampleRate,"audio_channels":$audioChannels,"audio_bitrate_bps":$audioBitrateBps}
    """.trimIndent()
}

class MoqCastException(message: String) : Exception(message)
internal class NativeError { var message: String? = null }
internal fun String.jsonEscape(): String = replace("\\", "\\\\").replace("\"", "\\\"")
