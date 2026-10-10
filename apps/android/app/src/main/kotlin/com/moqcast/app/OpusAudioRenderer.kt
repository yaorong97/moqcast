package com.moqcast.app

import android.media.AudioAttributes
import android.media.AudioFormat
import android.media.AudioTrack
import android.media.MediaCodec
import android.media.MediaFormat

/** Decodes MCA1-wrapped Opus packets and renders PCM through AudioTrack. */
class OpusAudioRenderer(sampleRate: Int = 48_000, channels: Int = 2) : AutoCloseable {
    private val channelMask = if (channels == 1) AudioFormat.CHANNEL_OUT_MONO else AudioFormat.CHANNEL_OUT_STEREO
    private val codec = MediaCodec.createDecoderByType(MediaFormat.MIMETYPE_AUDIO_OPUS)
    private val info = MediaCodec.BufferInfo()
    private val track: AudioTrack
    private var started = false
    private var released = false

    init {
        try {
            val format = MediaFormat.createAudioFormat(MediaFormat.MIMETYPE_AUDIO_OPUS, sampleRate, channels)
            format.setInteger(MediaFormat.KEY_MAX_INPUT_SIZE, 64 * 1024)
            codec.configure(format, null, null, 0)
            val min = AudioTrack.getMinBufferSize(sampleRate, channelMask, AudioFormat.ENCODING_PCM_16BIT)
            track = AudioTrack.Builder()
                .setAudioAttributes(AudioAttributes.Builder().setUsage(AudioAttributes.USAGE_MEDIA).setContentType(AudioAttributes.CONTENT_TYPE_MUSIC).build())
                .setAudioFormat(AudioFormat.Builder().setSampleRate(sampleRate).setChannelMask(channelMask).setEncoding(AudioFormat.ENCODING_PCM_16BIT).build())
                .setBufferSizeInBytes(min.coerceAtLeast(sampleRate * channels / 5 * 2))
                .setTransferMode(AudioTrack.MODE_STREAM)
                .build()
        } catch (error: Throwable) {
            runCatching { codec.release() }
            throw error
        }
    }

    fun start() {
        check(!released) { "audio renderer is released" }
        codec.start()
        started = true
        track.play()
    }

    @Synchronized
    fun decode(payload: ByteArray, timestampUs: Long) {
        if (!started || payload.size < 8 || payload[0] != 'M'.code.toByte() || payload[1] != 'C'.code.toByte() || payload[2] != 'A'.code.toByte() || payload[3] != '1'.code.toByte()) return
        val inputIndex = codec.dequeueInputBuffer(10_000)
        if (inputIndex < 0) return
        val input = codec.getInputBuffer(inputIndex) ?: return
        input.clear(); input.put(payload, 8, payload.size - 8)
        codec.queueInputBuffer(inputIndex, 0, payload.size - 8, timestampUs, 0)
        drain()
    }

    private fun drain() {
        while (started) {
            val index = codec.dequeueOutputBuffer(info, 0)
            if (index == MediaCodec.INFO_TRY_AGAIN_LATER) return
            if (index < 0) continue
            val output = codec.getOutputBuffer(index)
            if (output != null && info.size > 0) {
                output.position(info.offset); output.limit(info.offset + info.size)
                val pcm = ByteArray(info.size); output.get(pcm); track.write(pcm, 0, pcm.size)
            }
            codec.releaseOutputBuffer(index, false)
        }
    }

    override fun close() {
        if (released) return
        if (started) {
            runCatching { track.pause() }
            runCatching { track.flush() }
        }
        runCatching { track.release() }
        if (started) runCatching { codec.stop() }
        codec.release()
        started = false
        released = true
    }
}
