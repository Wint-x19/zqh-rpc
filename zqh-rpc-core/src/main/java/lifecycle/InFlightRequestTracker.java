package lifecycle;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 在途请求计数器。通过“先计数、再复查接收状态”避免开始排空与新请求进入之间的竞态。
 */
public final class InFlightRequestTracker {

    private final AtomicBoolean acceptingRequests = new AtomicBoolean(true);
    private final AtomicLong inFlightRequests = new AtomicLong();
    private final Object drainedMonitor = new Object();

    /**
     * 尝试取得一次请求执行许可。
     *
     * @return true 表示该请求已经计入在途请求，调用方必须在 finally 中 release
     */
    public boolean tryAcquire() {
        if (!acceptingRequests.get()) {
            return false;
        }
        inFlightRequests.incrementAndGet();
        if (acceptingRequests.get()) {
            return true;
        }
        release();
        return false;
    }

    public void release() {
        long remaining = inFlightRequests.decrementAndGet();
        if (remaining < 0L) {
            inFlightRequests.incrementAndGet();
            throw new IllegalStateException("在途请求计数不能小于 0");
        }
        if (remaining == 0L) {
            synchronized (drainedMonitor) {
                drainedMonitor.notifyAll();
            }
        }
    }

    /** 从这一刻开始不再允许新的业务请求进入。 */
    public void stopAcceptingRequests() {
        acceptingRequests.set(false);
        if (inFlightRequests.get() == 0L) {
            synchronized (drainedMonitor) {
                drainedMonitor.notifyAll();
            }
        }
    }

    public boolean awaitDrained(long timeout, TimeUnit unit) throws InterruptedException {
        if (unit == null) {
            throw new IllegalArgumentException("TimeUnit 不能为空");
        }
        long timeoutNanos = Math.max(0L, unit.toNanos(timeout));
        long deadline = System.nanoTime() + timeoutNanos;
        synchronized (drainedMonitor) {
            while (inFlightRequests.get() > 0L) {
                if (timeoutNanos <= 0L) {
                    return false;
                }
                long millis = TimeUnit.NANOSECONDS.toMillis(timeoutNanos);
                int nanos = (int) (timeoutNanos - TimeUnit.MILLISECONDS.toNanos(millis));
                drainedMonitor.wait(millis, nanos);
                timeoutNanos = deadline - System.nanoTime();
            }
            return true;
        }
    }

    public boolean isAcceptingRequests() {
        return acceptingRequests.get();
    }

    public long getInFlightRequests() {
        return inFlightRequests.get();
    }
}
