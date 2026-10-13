package com.moqcast.app

import android.media.AudioFormat
import android.media.AudioRecord
import android.media.AudioTimestamp
import android.media.MediaCodec
import android.media.MediaFormat
import android.media.MediaRecorder
import com.moqcast.sdk.MediaClock
import com.moqcast.sdk.MoqCastAndroidPublisher

/** Microphone PCM capture and platform Opus encoding (API 29+ devices). */
class OpusAudioCapture(
    private val publisher: MoqCastAndroidPublisher,
    private val sampleRate: Int = 48_000,
    private val channels: Int = 2,
    private val bitrate: Int = 64_000,
) : AutoCloseable {
    private val channelMask = if (channels == 1) AudioFormat.CHANNEL_IN_MONO else AudioFormat.CHANNEL_IN_STEREO
    private val frameSamples = sampleRate / 50
    private val recorder = AudioRecord(
        MediaRecorder.AudioSource.MIC, sampleRate, channelMask,
        AudioFormat.ENCODING_PCM_16BIT,
        AudioRecord.getMinBufferSize(sampleRate, channelMask, AudioFormat.ENCODING_PCM_16BIT).coerceAtLeast(frameSamples * channels * 2) * 2,
    )
    private val codec = MediaCodec.createEncoderByType(MediaFormat.MIMETYPE_AUDIO_OPUS)
    private val info = MediaCodec.BufferInfo()
    @Volatile private var closed = false

    fun start() {
        val format = MediaFormat.createAudioFormat(MediaFormat.MIMETYPE_AUDIO_OPUS, sampleRate, channels).apply {
            setInteger(MediaFormat.KEY_BIT_RATE, bitrate)
            setInteger(MediaFormat.KEY_MAX_INPUT_SIZE, frameSamples * channels * 2)
        }
        codec.configure(format, null, null, MediaCodec.CONFIGURE_FLAG_ENCODE)
        codec.start()
        recorder.startRecording()
        Thread({ loop() }, "moqcast-audio").start()
    }

    private fun loop() {
        val pcm = ByteArray(frameSamples * channels * 2)
        val stamp = AudioTimestamp()
        var framesRead = 0L
        while (!closed) {
            val read = recorder.read(pcm, 0, pcm.size)
            if (read <= 0) continue
            val captureUs = captureTimeUs(stamp, framesRead, read / (channels * 2))
            framesRead += read / (channels * 2)
            val index = codec.dequeueInputBuffer(10_000)
            if (index >= 0) {
                codec.getInputBuffer(index)?.apply { clear(); put(pcm, 0, read) }
                codec.queueInputBuffer(index, 0, read, captureUs, 0)
            }
            drain()
        }
    }

    /** Capture time of the first frame of this read, on the shared [MediaClock] base. */
    private fun captureTimeUs(stamp: AudioTimestamp, firstFrame: Long, frames: Int): Long {
        if (recorder.getTimestamp(stamp, AudioTimestamp.TIMEBASE_MONOTONIC) == AudioRecord.SUCCESS) {
            return (stamp.nanoTime + (firstFrame - stamp.framePosition) * 1_000_000_000L / sampleRate) / 1_000
        }
        return MediaClock.nowUs() - frames * 1_000_000L / sampleRate
    }

    private fun drain() {
        while (!closed) {
            val index = codec.dequeueOutputBuffer(info, 0)
            if (index == MediaCodec.INFO_TRY_AGAIN_LATER) return
            if (index < 0) continue
            val output = codec.getOutputBuffer(index)
            if (output != null && info.size > 0 && info.flags and MediaCodec.BUFFER_FLAG_CODEC_CONFIG == 0) {
                output.position(info.offset)
                output.limit(info.offset + info.size)
                val packet = ByteArray(info.size)
                output.get(packet)
                publisher.sendAudio(packet, info.presentationTimeUs, frameSamples * 1_000_000L / sampleRate)
            }
            codec.releaseOutputBuffer(index, false)
        }
    }

    override fun close() {
        closed = true
        runCatching { recorder.stop() }
        recorder.release()
        runCatching { codec.stop() }
        codec.release()
    }
}
