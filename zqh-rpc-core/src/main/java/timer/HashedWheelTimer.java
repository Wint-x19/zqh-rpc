package timer;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * 单线程哈希时间轮。任务插入、取消和到期处理平均为 O(1)。
 *
 * <p>回调在时间轮线程上执行，应保持轻量、非阻塞。</p>
 */
public final class HashedWheelTimer implements AutoCloseable {

    private static final int MAX_TRANSFER_PER_TICK = 100_000;
    private static final int STATE_INIT = 0;
    private static final int STATE_CANCELLED = 1;
    private static final int STATE_EXPIRED = 2;

    private final long tickDurationNanos;
    private final int wheelSize;
    private final int mask;
    private final Set<WheelTimeout>[] wheel;
    private final ConcurrentLinkedQueue<WheelTimeout> newTimeouts =
            new ConcurrentLinkedQueue<>();
    private final AtomicLong pendingTimeouts = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CountDownLatch started = new CountDownLatch(1);
    private final Thread worker;

    private volatile long startTime;
    private volatile long tick;

    @SuppressWarnings("unchecked")
    public HashedWheelTimer(long tickDuration,
                            TimeUnit unit,
                            int wheelSize,
                            String threadName) {
        if (tickDuration <= 0 || unit == null) {
            throw new IllegalArgumentException("tickDuration 必须大于 0");
        }
        if (wheelSize <= 0 || (wheelSize & (wheelSize - 1)) != 0) {
            throw new IllegalArgumentException("wheelSize 必须是 2 的幂");
        }
        this.tickDurationNanos = unit.toNanos(tickDuration);
        if (this.tickDurationNanos <= 0) {
            throw new IllegalArgumentException("tickDuration 精度过小");
        }
        this.wheelSize = wheelSize;
        this.mask = wheelSize - 1;
        this.wheel = new Set[wheelSize];
        for (int i = 0; i < wheelSize; i++) {
            this.wheel[i] = ConcurrentHashMap.newKeySet();
        }
        this.worker = new Thread(this::runWorker,
                threadName == null || threadName.trim().isEmpty()
                        ? "rpc-timeout-wheel" : threadName);
        this.worker.setDaemon(true);
        this.worker.start();
        awaitStart();
    }

    public Timeout schedule(Runnable task, long delay, TimeUnit unit) {
        if (task == null || unit == null) {
            throw new IllegalArgumentException("task 和 unit 不能为空");
        }
        if (closed.get()) {
            throw new RejectedExecutionException("时间轮已关闭");
        }

        long delayNanos = Math.max(0L, unit.toNanos(delay));
        long elapsed = Math.max(0L, System.nanoTime() - startTime);
        long deadline = safeAdd(elapsed, delayNanos);
        WheelTimeout timeout = new WheelTimeout(this, task, deadline);
        pendingTimeouts.incrementAndGet();
        newTimeouts.offer(timeout);
        if (closed.get()) {
            timeout.cancel();
            // close() 可能已经退出 worker，因此调度/关闭竞态时由调度线程兜底移除。
            if (newTimeouts.remove(timeout)) {
                timeout.markRemoved();
            }
            throw new RejectedExecutionException("时间轮已关闭");
        }
        return timeout;
    }

    public long pendingTimeouts() {
        return pendingTimeouts.get();
    }

    public int wheelSize() {
        return wheelSize;
    }

    public long tickDuration(TimeUnit unit) {
        return unit.convert(tickDurationNanos, TimeUnit.NANOSECONDS);
    }

    private void runWorker() {
        startTime = System.nanoTime();
        if (startTime == 0L) {
            startTime = 1L;
        }
        started.countDown();

        while (!closed.get()) {
            long elapsed = waitForNextTick();
            if (closed.get()) {
                break;
            }
            transferNewTimeouts();
            expireBucket(wheel[(int) (tick & mask)], elapsed);
            tick++;
        }
        clearAllTasks();
    }

    private long waitForNextTick() {
        long target = safeMultiply(tick + 1L, tickDurationNanos);
        while (!closed.get()) {
            long elapsed = System.nanoTime() - startTime;
            long sleepNanos = target - elapsed;
            if (sleepNanos <= 0L) {
                return elapsed;
            }
            LockSupport.parkNanos(this, sleepNanos);
            if (Thread.interrupted() && closed.get()) {
                return System.nanoTime() - startTime;
            }
        }
        return System.nanoTime() - startTime;
    }

    private void transferNewTimeouts() {
        for (int i = 0; i < MAX_TRANSFER_PER_TICK; i++) {
            WheelTimeout timeout = newTimeouts.poll();
            if (timeout == null) {
                return;
            }
            if (timeout.isCancelled()) {
                timeout.markRemoved();
                continue;
            }

            // slot 0 在第一个 tick 到期，因此使用 ceil(deadline/tick)-1。
            long calculatedTick = timeout.deadlineNanos <= 0L
                    ? 0L
                    : (timeout.deadlineNanos - 1L) / tickDurationNanos;
            long targetTick = Math.max(calculatedTick, tick);
            timeout.remainingRounds = (targetTick - tick) / wheelSize;
            Set<WheelTimeout> bucket = wheel[(int) (targetTick & mask)];
            timeout.bucket = bucket;
            bucket.add(timeout);

            // 处理 cancel 与入槽并发：cancel 可能在 bucket.add 之前发生。
            if (timeout.isCancelled() && bucket.remove(timeout)) {
                timeout.markRemoved();
            }
        }
    }

    private void expireBucket(Set<WheelTimeout> bucket, long elapsed) {
        for (WheelTimeout timeout : bucket) {
            if (timeout.isCancelled()) {
                if (bucket.remove(timeout)) {
                    timeout.markRemoved();
                }
                continue;
            }
            if (timeout.remainingRounds > 0L) {
                timeout.remainingRounds--;
                continue;
            }
            if (timeout.deadlineNanos <= elapsed && bucket.remove(timeout)) {
                timeout.expire();
                timeout.markRemoved();
            }
        }
    }

    private void awaitStart() {
        boolean interrupted = false;
        for (;;) {
            try {
                started.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void clearAllTasks() {
        WheelTimeout timeout;
        while ((timeout = newTimeouts.poll()) != null) {
            timeout.cancel();
            timeout.markRemoved();
        }
        for (Set<WheelTimeout> bucket : wheel) {
            for (WheelTimeout item : bucket) {
                item.cancel();
                if (bucket.remove(item)) {
                    item.markRemoved();
                }
            }
        }
        pendingTimeouts.set(0L);
    }

    private static long safeAdd(long left, long right) {
        if (right > 0L && left > Long.MAX_VALUE - right) {
            return Long.MAX_VALUE;
        }
        return left + right;
    }

    private static long safeMultiply(long left, long right) {
        if (left > 0L && right > Long.MAX_VALUE / left) {
            return Long.MAX_VALUE;
        }
        return left * right;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        worker.interrupt();
        if (Thread.currentThread() != worker) {
            try {
                worker.join(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public interface Timeout {

        boolean cancel();

        boolean isCancelled();

        boolean isExpired();
    }

    private static final class WheelTimeout implements Timeout {

        private final HashedWheelTimer timer;
        private final long deadlineNanos;
        private final AtomicReference<Runnable> task;
        private final AtomicInteger state = new AtomicInteger(STATE_INIT);
        private final AtomicBoolean removed = new AtomicBoolean(false);

        private volatile long remainingRounds;
        private volatile Set<WheelTimeout> bucket;

        private WheelTimeout(HashedWheelTimer timer, Runnable task, long deadlineNanos) {
            this.timer = timer;
            this.task = new AtomicReference<>(task);
            this.deadlineNanos = deadlineNanos;
        }

        @Override
        public boolean cancel() {
            if (!state.compareAndSet(STATE_INIT, STATE_CANCELLED)) {
                return false;
            }
            // 立即释放对 Future、连接上下文等大对象的引用。
            task.set(null);
            Set<WheelTimeout> currentBucket = bucket;
            if (currentBucket != null && currentBucket.remove(this)) {
                markRemoved();
            }
            return true;
        }

        @Override
        public boolean isCancelled() {
            return state.get() == STATE_CANCELLED;
        }

        @Override
        public boolean isExpired() {
            return state.get() == STATE_EXPIRED;
        }

        private void expire() {
            if (!state.compareAndSet(STATE_INIT, STATE_EXPIRED)) {
                return;
            }
            Runnable command = task.getAndSet(null);
            if (command != null) {
                try {
                    command.run();
                } catch (Throwable throwable) {
                    System.err.println("时间轮超时任务执行失败: " + throwable.getMessage());
                }
            }
        }

        private void markRemoved() {
            if (removed.compareAndSet(false, true)) {
                timer.pendingTimeouts.decrementAndGet();
            }
        }
    }
}
