package ru.quipy.common.utils

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

class LeakingBucketRateLimiter(ratePerSecond: Int, private val window: OngoingWindow) {
    init { require(ratePerSecond > 0) }

    private val second = TimeUnit.SECONDS.toNanos(1)
    private val intervalNanos = (second + ratePerSecond - 1) / ratePerSecond
    private val turn = ReentrantLock(true)
    private var nextStart = System.nanoTime()
    private val rollingWindow = second + minOf(intervalNanos, TimeUnit.MILLISECONDS.toNanos(10))
    private val starts = LongArray(ratePerSecond) { nextStart - rollingWindow }
    private var oldest = 0

    private fun acquire(latestStart: Long): Boolean {
        fun remaining() = latestStart - System.currentTimeMillis()
        if (!turn.tryLock(remaining(), TimeUnit.MILLISECONDS)) return false
        try {
            while (true) {
                val now = System.nanoTime()
                val wait = maxOf(nextStart - now, starts[oldest] + rollingWindow - now)
                if (wait <= 0) break
                if (wait >= TimeUnit.MILLISECONDS.toNanos(remaining())) return false
                TimeUnit.NANOSECONDS.sleep(wait)
            }
            val left = remaining()
            if (left <= 0 || !window.tryAcquire(Duration.ofMillis(left))) return false
            if (remaining() <= 0) {
                window.release()
                return false
            }
            val started = System.nanoTime()
            starts[oldest] = started
            oldest = (oldest + 1) % starts.size
            val late = (started - nextStart).coerceIn(0L, maxOf(intervalNanos, TimeUnit.MILLISECONDS.toNanos(16)))
            nextStart = started + intervalNanos - late
            return true
        } finally {
            turn.unlock()
        }
    }

    fun <T : Any> withPermit(latestStart: Long, action: () -> CompletableFuture<T>): CompletableFuture<T>? {
        if (!acquire(latestStart)) return null
        return try {
            action().whenComplete { _, _ -> window.release() }
        } catch (failure: Throwable) {
            window.release()
            throw failure
        }
    }
}
