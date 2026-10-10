package com.moqcast.app

import android.media.MediaCodec
import android.media.MediaFormat
import android.view.Surface

/** Synchronous H.264 decoder. The publisher sends SPS/PPS with each keyframe. */
class H264Decoder(surface: Surface, width: Int, height: Int) : AutoCloseable {
    private val codec = MediaCodec.createDecoderByType(MediaFormat.MIMETYPE_VIDEO_AVC)
    private val info = MediaCodec.BufferInfo()
    private var started = false
    private var released = false
    private var waitingForKeyframe = true

    init {
        try {
            val format = MediaFormat.createVideoFormat(MediaFormat.MIMETYPE_VIDEO_AVC, width, height)
            codec.configure(format, surface, null, 0)
        } catch (error: Throwable) {
            runCatching { codec.release() }
            throw error
        }
    }

    fun start() {
        check(!released) { "decoder is released" }
        codec.start()
        started = true
    }

    @Synchronized
    fun decode(payload: ByteArray, timestampUs: Long, keyframe: Boolean) {
        if (!started || (waitingForKeyframe && !keyframe)) return
        val inputIndex = codec.dequeueInputBuffer(10_000)
        if (inputIndex < 0) return
        val input = codec.getInputBuffer(inputIndex) ?: return
        input.clear()
        input.put(payload)
        codec.queueInputBuffer(inputIndex, 0, payload.size, timestampUs, 0)
        if (keyframe) waitingForKeyframe = false
        drain()
    }

    private fun drain() {
        while (started) {
            val index = codec.dequeueOutputBuffer(info, 0)
            if (index == MediaCodec.INFO_TRY_AGAIN_LATER) return
            if (index >= 0) codec.releaseOutputBuffer(index, true)
        }
    }

    override fun close() {
        if (released) return
        if (started) runCatching { codec.stop() }
        codec.release()
        started = false
        released = true
    }
}
