package com.moqcast.sdk

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors

/** Native calls run outside the short state lock. A lease pins the native handle. */
internal class SubscriberLifetime(
    private var handle: Long,
    private val cancelNative: (Long) -> Unit,
    private val finishNative: (Long) -> Unit,
    private val finisher: Executor = finishExecutor,
) {
    private enum class State { OPEN, CLOSING, CLOSED }
    private val lock = Any()
    private var state = State.OPEN
    private var leases = 0
    private var finishClaimed = false
    private val closed = CountDownLatch(1)

    fun <T> call(operation: (Long) -> T): T {
        val leasedHandle = synchronized(lock) {
            check(state == State.OPEN) { "subscriber is closed" }
            leases++
            handle
        }
        try { return operation(leasedHandle) } finally { release() }
    }

    fun cancel() {
        val leasedHandle = synchronized(lock) {
            if (state != State.OPEN) return
            leases++
            handle
        }
        try { cancelNative(leasedHandle) } finally { release() }
    }

    fun close() {
        val leasedHandle = synchronized(lock) {
            if (state != State.OPEN) return
            state = State.CLOSING
            // Cancel is itself a call: finish cannot free its handle mid-call.
            leases++
            handle
        }
        try { cancelNative(leasedHandle) } finally { release() }
    }

    /** Worker-only barrier, never used by close or UI code. */
    fun awaitClosed() { closed.await() }

    private fun release() {
        val finishingHandle = synchronized(lock) {
            leases--
            if (state != State.CLOSING || leases != 0 || finishClaimed) return
            finishClaimed = true
            handle.also { handle = 0L }
        }
        finisher.execute {
            try { finishNative(finishingHandle) } finally {
                synchronized(lock) { state = State.CLOSED }
                closed.countDown()
            }
        }
    }

    companion object {
        // Separate from reader executors; never shut down while handles are live.
        private val finishExecutor = Executors.newCachedThreadPool { runnable ->
            Thread(runnable, "moqcast-subscriber-finish").apply { isDaemon = true }
        }
    }
}
