package timer;

import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class HashedWheelTimerTest {

    @Test
    public void shouldExpireAndCancelTimeouts() throws Exception {
        HashedWheelTimer timer = new HashedWheelTimer(
                10L, TimeUnit.MILLISECONDS, 64, "hashed-wheel-test");
        try {
            CountDownLatch expired = new CountDownLatch(1);
            AtomicBoolean cancelledTaskRan = new AtomicBoolean(false);
            timer.schedule(expired::countDown, 30L, TimeUnit.MILLISECONDS);
            HashedWheelTimer.Timeout cancelled = timer.schedule(
                    () -> cancelledTaskRan.set(true), 40L, TimeUnit.MILLISECONDS);
            Assert.assertTrue(cancelled.cancel());

            Assert.assertTrue(expired.await(1L, TimeUnit.SECONDS));
            awaitPendingCount(timer, 0L);
            Assert.assertFalse(cancelledTaskRan.get());
            Assert.assertTrue(cancelled.isCancelled());
        } finally {
            timer.close();
        }
    }

    @Test
    public void shouldPurgeManyCancelledLongTimeouts() throws Exception {
        HashedWheelTimer timer = new HashedWheelTimer(
                10L, TimeUnit.MILLISECONDS, 64, "hashed-wheel-cancel-test");
        try {
            List<HashedWheelTimer.Timeout> timeouts = new ArrayList<>();
            for (int i = 0; i < 10_000; i++) {
                timeouts.add(timer.schedule(() -> {
                }, 1L, TimeUnit.HOURS));
            }
            for (HashedWheelTimer.Timeout timeout : timeouts) {
                timeout.cancel();
            }
            awaitPendingCount(timer, 0L);
        } finally {
            timer.close();
        }
    }

    @Test
    public void shouldExpireAfterMultipleWheelRounds() throws Exception {
        HashedWheelTimer timer = new HashedWheelTimer(
                10L, TimeUnit.MILLISECONDS, 8, "hashed-wheel-rounds-test");
        try {
            CountDownLatch expired = new CountDownLatch(1);
            AtomicLong firedAt = new AtomicLong();
            long scheduledAt = System.nanoTime();
            timer.schedule(() -> {
                firedAt.set(System.nanoTime());
                expired.countDown();
            }, 130L, TimeUnit.MILLISECONDS);

            Assert.assertTrue(expired.await(1L, TimeUnit.SECONDS));
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(firedAt.get() - scheduledAt);
            Assert.assertTrue("跨圈任务不应在第一圈提前执行", elapsedMillis >= 120L);
            awaitPendingCount(timer, 0L);
        } finally {
            timer.close();
        }
    }

    @Test
    public void shouldRejectSchedulingAfterCloseWithoutLeakingPendingCount() {
        HashedWheelTimer timer = new HashedWheelTimer(
                10L, TimeUnit.MILLISECONDS, 64, "hashed-wheel-close-test");
        timer.close();
        try {
            timer.schedule(() -> {
            }, 1L, TimeUnit.SECONDS);
            Assert.fail("关闭后不应接受新任务");
        } catch (RejectedExecutionException expected) {
            Assert.assertEquals(0L, timer.pendingTimeouts());
        }
    }

    private void awaitPendingCount(HashedWheelTimer timer, long expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2L);
        while (timer.pendingTimeouts() != expected && System.nanoTime() < deadline) {
            Thread.sleep(10L);
        }
        Assert.assertEquals(expected, timer.pendingTimeouts());
    }
}
