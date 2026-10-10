package com.moqcast.sdk

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import org.junit.Assert.*
import org.junit.Test

class SubscriberLifetimeTest {
    private class QueuedFinisher : Executor {
        val tasks = mutableListOf<Runnable>()
        override fun execute(command: Runnable) { synchronized(tasks) { tasks.add(command) } }
        fun runFinish() { synchronized(tasks) { tasks.single() }.run() }
        fun count() = synchronized(tasks) { tasks.size }
    }

    @Test fun closeCancelsReaderAndFinishesOnlyAfterLastLease() {
        val entered = CountDownLatch(1)
        val cancelled = CountDownLatch(1)
        val mayReturn = CountDownLatch(1)
        val finished = AtomicInteger()
        val finisher = QueuedFinisher()
        val gate = SubscriberLifetime(17L, { assertEquals(17L, it); cancelled.countDown() }, {
            assertEquals(17L, it); finished.incrementAndGet()
        }, finisher)
        val reader = Thread {
            gate.call {
                entered.countDown()
                assertTrue(cancelled.await(2, TimeUnit.SECONDS))
                assertTrue(mayReturn.await(2, TimeUnit.SECONDS))
            }
        }
        reader.start()
        assertTrue(entered.await(2, TimeUnit.SECONDS))
        gate.close()
        gate.close()
        assertEquals(0, finisher.count())
        assertClosed { gate.call { fail("new native call after close") } }
        mayReturn.countDown()
        reader.join(2000)
        assertFalse(reader.isAlive)
        assertEquals(1, finisher.count())
        finisher.runFinish()
        gate.awaitClosed()
        assertEquals(1, finished.get())
        gate.cancel()
        gate.close()
        assertEquals(1, finisher.count())
    }

    @Test fun concurrentCancelLeasePinsHandleAcrossClose() {
        val cancelEntered = CountDownLatch(1)
        val releaseCancel = CountDownLatch(1)
        val cancels = AtomicInteger()
        val finishes = AtomicInteger()
        val finisher = QueuedFinisher()
        val gate = SubscriberLifetime(23L, {
            if (cancels.incrementAndGet() == 1) {
                cancelEntered.countDown()
                assertTrue(releaseCancel.await(2, TimeUnit.SECONDS))
            }
        }, { finishes.incrementAndGet() }, finisher)
        val cancelThread = Thread { gate.cancel() }
        cancelThread.start()
        assertTrue(cancelEntered.await(2, TimeUnit.SECONDS))
        gate.close()
        assertEquals(0, finisher.count())
        releaseCancel.countDown()
        cancelThread.join(2000)
        assertFalse(cancelThread.isAlive)
        assertEquals(1, finisher.count())
        finisher.runFinish()
        assertEquals(1, finishes.get())
    }

    @Test fun throwingCallReturnsItsLeaseAndCloseDoesNotRunFinishInline() {
        val finishes = AtomicInteger()
        val finisher = QueuedFinisher()
        val gate = SubscriberLifetime(7L, {}, { finishes.incrementAndGet() }, finisher)
        try { gate.call<Unit> { throw IllegalArgumentException("fake native failure") } }
        catch (_: IllegalArgumentException) { }
        gate.close()
        assertEquals(0, finishes.get())
        assertEquals(1, finisher.count())
        finisher.runFinish()
        assertEquals(1, finishes.get())
    }

    private fun assertClosed(call: () -> Unit) {
        try { call(); fail("expected closed gate") } catch (_: IllegalStateException) { }
    }
}
