package com.moqcast.sdk

import android.os.SystemClock
import kotlin.math.abs

/** Shared capture clock for [MoqCastAndroidPublisher]: `CLOCK_MONOTONIC` microseconds. */
object MediaClock {
    fun nowUs(): Long = System.nanoTime() / 1_000

    /**
     * Camera sensor timestamps use either `CLOCK_MONOTONIC` or
     * `CLOCK_BOOTTIME` depending on the device (SENSOR_INFO_TIMESTAMP_SOURCE).
     * Boot-time stamps are shifted onto the monotonic base; the two clocks only
     * differ by time spent in deep sleep, so the nearer one is the source.
     */
    fun fromCameraTimestampNs(timestampNs: Long): Long {
        val monotonicNs = System.nanoTime()
        val bootNs = SystemClock.elapsedRealtimeNanos()
        val shifted = if (abs(bootNs - timestampNs) < abs(monotonicNs - timestampNs)) {
            timestampNs - (bootNs - monotonicNs)
        } else {
            timestampNs
        }
        return shifted / 1_000
    }
}
