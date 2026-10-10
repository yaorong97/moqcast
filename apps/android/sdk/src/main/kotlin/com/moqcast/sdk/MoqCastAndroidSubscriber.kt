package com.moqcast.sdk

/** Blocking subscriber facade; call [next] from a dedicated worker thread. */
class MoqCastAndroidSubscriber private constructor(handle: Long) : AutoCloseable {
    private val lifetime = SubscriberLifetime(handle, ::nativeCancel, ::nativeFinish)

    companion object {
        init { System.loadLibrary("moqcast_android_jni") }
        @JvmStatic
        @Throws(MoqCastException::class)
        fun connect(config: SubscriberConfig): MoqCastAndroidSubscriber {
            val error = NativeError()
            val handle = nativeCreate(config.toJson(), error)
            if (handle == 0L) throw MoqCastException(error.message ?: "failed to create subscriber")
            return MoqCastAndroidSubscriber(handle)
        }

        @JvmStatic private external fun nativeCreate(configJson: String, error: NativeError): Long
    }

    @Throws(MoqCastException::class)
    fun next(): MediaObject? = lifetime.call { handle ->
        val output = MediaObject()
        val error = NativeError()
        when (nativeNext(handle, output, error)) {
            1 -> output
            0 -> null
            else -> throw MoqCastException(error.message ?: "failed to receive media")
        }
    }

    @Throws(MoqCastException::class)
    fun requestKeyframe(track: String = "camera/main/video", reason: String = "android_viewer_start") = lifetime.call { handle ->
        val error = NativeError()
        if (!nativeRequestKeyframe(handle, track, reason, error)) {
            throw MoqCastException(error.message ?: "failed to request keyframe")
        }
    }

    /** Nonblocking signal; can safely overlap a reader call. */
    fun cancel() = lifetime.cancel()

    /** Rejects new calls, cancels active calls and schedules unique background finish. */
    override fun close() = lifetime.close()

    /** Wait for native reclamation on a worker, never the UI thread. */
    fun awaitClosed() = lifetime.awaitClosed()

    private external fun nativeCancel(handle: Long)
    private external fun nativeNext(handle: Long, output: MediaObject, error: NativeError): Int
    private external fun nativeRequestKeyframe(handle: Long, track: String, reason: String, error: NativeError): Boolean
    private external fun nativeFinish(handle: Long)
}

data class SubscriberConfig(
    val signalingUrl: String,
    val tenantId: String,
    val roomId: String,
    val userId: String,
    val publisherId: String,
    val videoTrack: String = "camera/main/video",
    val audioTrack: String? = "microphone/main/audio",
    val videoCodec: String = "h264",
    val videoWidth: Int = 1280,
    val videoHeight: Int = 720,
    val videoFps: Int = 30,
    val videoBitrateBps: Int = 2_000_000,
    val audioSampleRate: Int = 48_000,
    val audioChannels: Int = 2,
    val insecure: Boolean = false,
) {
    fun toJson(): String = """
        {"signaling_url":"${signalingUrl.jsonEscape()}","tenant_id":"${tenantId.jsonEscape()}","room_id":"${roomId.jsonEscape()}","user_id":"${userId.jsonEscape()}","publisher_id":"${publisherId.jsonEscape()}","video_track":"${videoTrack.jsonEscape()}","audio_track":${audioTrack?.let { "\"${it.jsonEscape()}\"" } ?: "null"},"video_codec":"${videoCodec.jsonEscape()}","video_width":$videoWidth,"video_height":$videoHeight,"video_fps":$videoFps,"video_bitrate_bps":$videoBitrateBps,"audio_sample_rate":$audioSampleRate,"audio_channels":$audioChannels,"insecure":$insecure}
    """.trimIndent()
}

class MediaObject {
    var kind: Int = 0
    var payload: ByteArray = ByteArray(0)
    var timestampUs: Long = 0
    var durationUs: Long = 0
    var keyframe: Boolean = false
}
