package com.moqcast.app

import android.Manifest
import android.content.pm.PackageManager
import android.os.Bundle
import android.view.SurfaceView
import android.view.View
import android.widget.Button
import android.widget.LinearLayout
import android.widget.TextView
import androidx.activity.ComponentActivity
import androidx.camera.core.CameraSelector
import androidx.camera.core.ImageAnalysis
import androidx.camera.lifecycle.ProcessCameraProvider
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import com.moqcast.sdk.MoqCastAndroidPublisher
import com.moqcast.sdk.MoqCastAndroidSubscriber
import com.moqcast.sdk.PublisherConfig
import com.moqcast.sdk.SubscriberConfig
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

/** Android demo host for CameraX publishing and MediaCodec/AudioTrack playback. */
class MainActivity : ComponentActivity() {
    private val permissionRequest = 1001
    private lateinit var cameraExecutor: ExecutorService
    private lateinit var status: TextView
    private var publisher: MoqCastAndroidPublisher? = null
    private var encoder: H264Encoder? = null
    private var audio: OpusAudioCapture? = null
    @Volatile private var running = false
    private val viewingExecutor = Executors.newSingleThreadExecutor()
    private var viewingContext: ViewingContext? = null // UI-thread owned, including STARTING
    private var viewingGeneration = 0L
    private var destroyed = false

    private class ViewingContext(val generation: Long) {
        private val lock = Any()
        @Volatile var cancelled = false
            private set
        private var session: MoqCastAndroidSubscriber? = null

        fun attach(value: MoqCastAndroidSubscriber): Boolean {
            val accepted = synchronized(lock) {
                if (cancelled) false else { session = value; true }
            }
            if (!accepted) value.cancel()
            return accepted
        }

        fun cancel() {
            val current = synchronized(lock) { cancelled = true; session }
            current?.cancel()
        }

        fun detach() { synchronized(lock) { session = null } }
    }
    private lateinit var videoSurface: SurfaceView

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        cameraExecutor = Executors.newSingleThreadExecutor()

        status = TextView(this).apply { textSize = 16f }
        val version = runCatching { MoqCastAndroidPublisher.sdkVersion() }
            .getOrElse { "native library unavailable" }
        status.text = "状态：未连接\nSDK：$version"

        videoSurface = SurfaceView(this).apply { visibility = View.GONE }

        val connect = Button(this).apply {
            text = "连接并发布"
            setOnClickListener {
                if (running) stopPublishing() else startPublishing()
            }
        }
        val watch = Button(this).apply {
            text = "观看发布者"
            setOnClickListener { if (viewingContext != null) stopViewing() else startViewing() }
        }

        setContentView(LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(32, 48, 32, 32)
            addView(status)
            addView(connect)
            addView(watch)
            addView(videoSurface, LinearLayout.LayoutParams(-1, 600))
        })
    }

    private fun startPublishing() {
        if (viewingContext != null) { status.text = "状态：请等待观看任务停止"; return }
        if (!hasPermissions()) {
            ActivityCompat.requestPermissions(this, arrayOf(Manifest.permission.CAMERA, Manifest.permission.RECORD_AUDIO), permissionRequest)
            return
        }
        status.text = "状态：连接中"
        cameraExecutor.execute {
            try {
                val config = publisherConfig()
                val session = MoqCastAndroidPublisher.connect(config)
                val h264 = H264Encoder(config.width, config.height, config.bitrateBps, config.fps)
                h264.start()
                publisher = session
                encoder = h264
                val audioCapture = OpusAudioCapture(session, config.audioSampleRate, config.audioChannels, config.audioBitrateBps)
                audioCapture.start()
                audio = audioCapture
                running = true
                runOnUiThread { status.text = "状态：发布中（${config.width}x${config.height}）" }
                bindCamera(h264, session)
            } catch (error: Throwable) {
                audio?.close()
                audio = null
                publisher?.close()
                publisher = null
                encoder?.close()
                encoder = null
                running = false
                runOnUiThread { status.text = "状态：错误：${error.message ?: error.javaClass.simpleName}" }
            }
        }
    }

    private fun bindCamera(h264: H264Encoder, session: MoqCastAndroidPublisher) {
        val future = ProcessCameraProvider.getInstance(this)
        future.addListener({
            try {
                val cameraProvider = future.get()
                val analysis = ImageAnalysis.Builder()
                    .setTargetResolution(android.util.Size(h264.width, h264.height))
                    .setBackpressureStrategy(ImageAnalysis.STRATEGY_KEEP_ONLY_LATEST)
                    .build()
                analysis.setAnalyzer(cameraExecutor) { image ->
                    try {
                        val timestampUs = image.imageInfo.timestamp / 1_000
                        h264.encode(image) { bytes, ptsUs, keyframe ->
                            session.sendVideo(bytes, ptsUs, 33_333, keyframe)
                        }
                    } catch (error: Throwable) {
                        runOnUiThread { status.text = "状态：编码错误：${error.message ?: "unknown"}" }
                    } finally {
                        image.close()
                    }
                }
                cameraProvider.unbindAll()
                cameraProvider.bindToLifecycle(this, CameraSelector.DEFAULT_BACK_CAMERA, analysis)
            } catch (error: Throwable) {
                runOnUiThread { status.text = "状态：相机错误：${error.message ?: "unknown"}" }
            }
        }, ContextCompat.getMainExecutor(this))
    }

    private fun stopPublishing() {
        running = false
        cameraExecutor.execute {
            audio?.close()
            audio = null
            publisher?.close()
            publisher = null
            encoder?.close()
            encoder = null
            runOnUiThread { status.text = "状态：已停止" }
        }
    }

    private fun startViewing() {
        if (destroyed || viewingContext != null) return
        if (running) { status.text = "状态：请先停止发布"; return }
        // Install STARTING before connect is submitted. Stop can cancel a late connection.
        val context = ViewingContext(++viewingGeneration)
        viewingContext = context
        status.text = "状态：观看连接中"
        videoSurface.visibility = View.VISIBLE
        val surface = videoSurface.holder.surface
        viewingExecutor.execute {
            var session: MoqCastAndroidSubscriber? = null
            var h264: H264Decoder? = null
            var opus: OpusAudioRenderer? = null
            var failure: Throwable? = null
            try {
                if (!context.cancelled) {
                    val config = subscriberConfig()
                    val connected = MoqCastAndroidSubscriber.connect(config)
                    session = connected
                    if (context.attach(connected)) {
                        runCatching { connected.requestKeyframe(config.videoTrack, "android_viewer_start") }
                        if (!context.cancelled) {
                            if (!surface.isValid) error("视频渲染 Surface 尚未就绪，请重试")
                            val video = H264Decoder(surface, config.videoWidth, config.videoHeight)
                            h264 = video // Record ownership before start can throw.
                            video.start()
                            if (!context.cancelled && config.audioTrack != null) {
                                val renderer = OpusAudioRenderer(config.audioSampleRate, config.audioChannels)
                                opus = renderer
                                renderer.start()
                            }
                            runOnUiThread {
                                if (!destroyed && viewingContext === context && !context.cancelled) {
                                    status.text = "状态：观看中（${config.videoWidth}x${config.videoHeight}）"
                                }
                            }
                            while (!context.cancelled) {
                                val media = connected.next() ?: break
                                if (context.cancelled) break
                                if (media.kind == 1) video.decode(media.payload, media.timestampUs, media.keyframe)
                                else if (media.kind == 2) opus?.decode(media.payload, media.timestampUs)
                            }
                        }
                    }
                }
            } catch (error: Throwable) {
                failure = error
            } finally {
                // Only this worker owns resource closure, including partially started resources.
                runCatching { opus?.close() }
                runCatching { h264?.close() }
                session?.let {
                    runCatching { it.close() }
                    // Prevent restart until background native finish actually completes.
                    it.awaitClosed()
                }
                context.detach()
                val error = failure
                runOnUiThread {
                    if (viewingContext === context) {
                        viewingContext = null
                        if (!destroyed) {
                            videoSurface.visibility = View.GONE
                            status.text = if (!context.cancelled && error != null) {
                                "状态：观看错误：${error.message ?: error.javaClass.simpleName}"
                            } else "状态：已停止观看"
                        }
                    }
                }
            }
        }
    }

    private fun stopViewing() {
        viewingContext?.cancel()
        status.text = "状态：正在停止观看"
    }

    private fun publisherConfig() = PublisherConfig(
        signalingUrl = intent.getStringExtra("signaling_url") ?: "https://localhost:4443",
        tenantId = intent.getStringExtra("tenant_id") ?: "demo",
        roomId = intent.getStringExtra("room_id") ?: "demo",
        userId = intent.getStringExtra("user_id") ?: "android",
        audioTrack = "microphone/main/audio",
    )

    private fun subscriberConfig() = SubscriberConfig(
        signalingUrl = intent.getStringExtra("signaling_url") ?: "https://localhost:4443",
        tenantId = intent.getStringExtra("tenant_id") ?: "demo",
        roomId = intent.getStringExtra("room_id") ?: "demo",
        userId = intent.getStringExtra("user_id") ?: "android-viewer",
        publisherId = intent.getStringExtra("publisher_id") ?: error("缺少 publisher_id"),
        videoTrack = intent.getStringExtra("video_track") ?: "camera/main/video",
        audioTrack = intent.getStringExtra("audio_track") ?: "microphone/main/audio",
        videoWidth = intent.getIntExtra("video_width", 1280),
        videoHeight = intent.getIntExtra("video_height", 720),
        audioSampleRate = intent.getIntExtra("audio_sample_rate", 48_000),
        audioChannels = intent.getIntExtra("audio_channels", 2),
        insecure = intent.getBooleanExtra("insecure", false),
    )

    private fun hasPermissions() = ContextCompat.checkSelfPermission(this, Manifest.permission.CAMERA) == PackageManager.PERMISSION_GRANTED &&
        ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode == permissionRequest && grantResults.all { it == PackageManager.PERMISSION_GRANTED }) startPublishing()
        else status.text = "状态：需要相机和麦克风权限"
    }

    override fun onDestroy() {
        destroyed = true
        viewingContext?.cancel()
        running = false
        publisher?.close()
        publisher = null
        audio?.close()
        audio = null
        encoder?.close()
        encoder = null
        // Do not queue cancellation behind next, interrupt readers, or close their resources here.
        viewingExecutor.shutdown()
        cameraExecutor.shutdownNow()
        super.onDestroy()
    }
}
