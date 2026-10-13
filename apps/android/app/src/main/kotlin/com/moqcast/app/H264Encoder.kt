package com.moqcast.app

import android.media.MediaCodec
import android.media.MediaCodecInfo
import android.media.MediaFormat
import androidx.camera.core.ImageProxy
import com.moqcast.sdk.MediaClock
import java.nio.ByteBuffer

/** Small synchronous H.264 encoder adapter for CameraX ImageAnalysis frames. */
class H264Encoder(
    val width: Int,
    val height: Int,
    private val bitrate: Int,
    private val fps: Int,
) : AutoCloseable {
    private val codec = MediaCodec.createEncoderByType(MediaFormat.MIMETYPE_VIDEO_AVC)
    private val bufferInfo = MediaCodec.BufferInfo()
    private var codecConfig: ByteArray = ByteArray(0)
    private var started = false

    fun start() {
        val format = MediaFormat.createVideoFormat(MediaFormat.MIMETYPE_VIDEO_AVC, width, height).apply {
            val capabilities = codec.codecInfo.getCapabilitiesForType(MediaFormat.MIMETYPE_VIDEO_AVC)
            val color = capabilities.colorFormats.firstOrNull {
                it == MediaCodecInfo.CodecCapabilities.COLOR_FormatYUV420Flexible ||
                    it == MediaCodecInfo.CodecCapabilities.COLOR_FormatYUV420Planar ||
                    it == MediaCodecInfo.CodecCapabilities.COLOR_FormatYUV420SemiPlanar
            } ?: error("H.264 encoder has no YUV420 input format")
            setInteger(MediaFormat.KEY_COLOR_FORMAT, color)
            setInteger(MediaFormat.KEY_BIT_RATE, bitrate)
            setInteger(MediaFormat.KEY_FRAME_RATE, fps)
            setInteger(MediaFormat.KEY_I_FRAME_INTERVAL, 1)
        }
        codec.configure(format, null, null, MediaCodec.CONFIGURE_FLAG_ENCODE)
        codec.start()
        started = true
    }

    fun encode(image: ImageProxy, onFrame: (ByteArray, Long, Boolean) -> Unit) {
        check(started) { "encoder is not started" }
        val inputIndex = codec.dequeueInputBuffer(10_000)
        if (inputIndex < 0) return
        val input = codec.getInputBuffer(inputIndex) ?: return
        input.clear()
        writeI420(image, input)
        codec.queueInputBuffer(inputIndex, 0, input.position(), MediaClock.fromCameraTimestampNs(image.imageInfo.timestamp), 0)
        drain(onFrame)
    }

    private fun drain(onFrame: (ByteArray, Long, Boolean) -> Unit) {
        while (true) {
            val index = codec.dequeueOutputBuffer(bufferInfo, 0)
            if (index == MediaCodec.INFO_TRY_AGAIN_LATER) return
            if (index == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED) continue
            if (index < 0) continue
            val output = codec.getOutputBuffer(index)
            if (output != null && bufferInfo.size > 0 && bufferInfo.flags and MediaCodec.BUFFER_FLAG_CODEC_CONFIG != 0) {
                output.position(bufferInfo.offset)
                output.limit(bufferInfo.offset + bufferInfo.size)
                codecConfig = ByteArray(bufferInfo.size).also { output.get(it) }
            } else if (output != null && bufferInfo.size > 0) {
                output.position(bufferInfo.offset)
                output.limit(bufferInfo.offset + bufferInfo.size)
                val keyframe = bufferInfo.flags and MediaCodec.BUFFER_FLAG_KEY_FRAME != 0
                val payload = ByteArray(bufferInfo.size).also { output.get(it) }
                val frame = if (keyframe && codecConfig.isNotEmpty()) codecConfig + payload else payload
                onFrame(frame, bufferInfo.presentationTimeUs, keyframe)
            }
            codec.releaseOutputBuffer(index, false)
        }
    }

    private fun writeI420(image: ImageProxy, target: ByteBuffer) {
        val planes = image.planes
        copyPlane(planes[0].buffer, planes[0].rowStride, planes[0].pixelStride, width, height, target)
        copyPlane(planes[1].buffer, planes[1].rowStride, planes[1].pixelStride, width / 2, height / 2, target)
        copyPlane(planes[2].buffer, planes[2].rowStride, planes[2].pixelStride, width / 2, height / 2, target)
    }

    private fun copyPlane(source: ByteBuffer, rowStride: Int, pixelStride: Int, planeWidth: Int, planeHeight: Int, target: ByteBuffer) {
        val bytes = ByteArray(rowStride)
        for (row in 0 until planeHeight) {
            source.position(row * rowStride)
            if (pixelStride == 1) {
                source.get(bytes, 0, planeWidth)
                target.put(bytes, 0, planeWidth)
            } else {
                for (column in 0 until planeWidth) {
                    target.put(source.get(row * rowStride + column * pixelStride))
                }
            }
        }
    }

    override fun close() {
        if (started) codec.stop()
        codec.release()
        started = false
    }
}
