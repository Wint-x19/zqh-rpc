package circuitbreaker;

import java.util.function.LongSupplier;

/**
 * 基于最近 N 次调用失败率与慢调用比例的实例级熔断器。
 * CLOSED 达到失败率阈值或慢调用比例阈值后转 OPEN，等待后转 HALF_OPEN 进行有界探测。
 */
public final class CircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private static final byte BIT_FAILED = 1;
    private static final byte BIT_SLOW = 1 << 1;

    private final int windowSize;
    private final int minimumCalls;
    private final double failureRateThreshold;
    private final long slowCallDurationThresholdNanos;
    private final double slowCallRateThreshold;
    private final long openDurationNanos;
    private final int halfOpenPermittedCalls;
    private final LongSupplier nanoTime;
    private final byte[] outcomeWindow;

    private State state = State.CLOSED;
    private int windowIndex;
    private int recordedCalls;
    private int recordedFailures;
    private int recordedSlowCalls;
    private long openedAtNanos;
    private int halfOpenInFlight;
    private int halfOpenCompleted;
    private int halfOpenFailures;
    private int halfOpenSlowCalls;

    public CircuitBreaker(int windowSize,
                          int minimumCalls,
                          double failureRateThreshold,
                          long openDurationMillis,
                          int halfOpenPermittedCalls) {
        this(windowSize, minimumCalls, failureRateThreshold, 0L, 0D,
                openDurationMillis, halfOpenPermittedCalls, System::nanoTime);
    }

    public CircuitBreaker(int windowSize,
                          int minimumCalls,
                          double failureRateThreshold,
                          long slowCallDurationThresholdMillis,
                          double slowCallRateThreshold,
                          long openDurationMillis,
                          int halfOpenPermittedCalls) {
        this(windowSize, minimumCalls, failureRateThreshold,
                slowCallDurationThresholdMillis, slowCallRateThreshold,
                openDurationMillis, halfOpenPermittedCalls, System::nanoTime);
    }

    CircuitBreaker(int windowSize,
                   int minimumCalls,
                   double failureRateThreshold,
                   long openDurationMillis,
                   int halfOpenPermittedCalls,
                   LongSupplier nanoTime) {
        this(windowSize, minimumCalls, failureRateThreshold, 0L, 0D,
                openDurationMillis, halfOpenPermittedCalls, nanoTime);
    }

    CircuitBreaker(int windowSize,
                   int minimumCalls,
                   double failureRateThreshold,
                   long slowCallDurationThresholdMillis,
                   double slowCallRateThreshold,
                   long openDurationMillis,
                   int halfOpenPermittedCalls,
                   LongSupplier nanoTime) {
        if (windowSize <= 0 || minimumCalls <= 0 || minimumCalls > windowSize) {
            throw new IllegalArgumentException("minimumCalls 必须介于 1 和 windowSize 之间");
        }
        if (failureRateThreshold <= 0D || failureRateThreshold > 100D
                || Double.isNaN(failureRateThreshold)) {
            throw new IllegalArgumentException("failureRateThreshold 必须介于 (0, 100]");
        }
        if (slowCallDurationThresholdMillis < 0L) {
            throw new IllegalArgumentException("slowCallDurationThresholdMillis 不能小于 0");
        }
        if (slowCallDurationThresholdMillis > 0L
                && (slowCallRateThreshold <= 0D || slowCallRateThreshold > 100D
                || Double.isNaN(slowCallRateThreshold))) {
            throw new IllegalArgumentException("slowCallRateThreshold 必须介于 (0, 100]");
        }
        if (openDurationMillis <= 0L || halfOpenPermittedCalls <= 0 || nanoTime == null) {
            throw new IllegalArgumentException("熔断等待时间和半开探测数必须大于 0");
        }
        this.windowSize = windowSize;
        this.minimumCalls = minimumCalls;
        this.failureRateThreshold = failureRateThreshold;
        this.slowCallDurationThresholdNanos = slowCallDurationThresholdMillis > 0L
                ? multiplyMillisToNanos(slowCallDurationThresholdMillis)
                : 0L;
        this.slowCallRateThreshold = slowCallDurationThresholdMillis > 0L
                ? slowCallRateThreshold
                : 0D;
        this.openDurationNanos = multiplyMillisToNanos(openDurationMillis);
        this.halfOpenPermittedCalls = halfOpenPermittedCalls;
        this.nanoTime = nanoTime;
        this.outcomeWindow = new byte[windowSize];
    }

    public synchronized boolean tryAcquirePermission() {
        if (state == State.OPEN) {
            long elapsed = nanoTime.getAsLong() - openedAtNanos;
            if (elapsed < openDurationNanos) {
                return false;
            }
            state = State.HALF_OPEN;
            resetHalfOpenCounters();
        }
        if (state == State.HALF_OPEN) {
            if (halfOpenInFlight + halfOpenCompleted >= halfOpenPermittedCalls) {
                return false;
            }
            halfOpenInFlight++;
        }
        return true;
    }

    public synchronized void onSuccess() {
        onSuccess(0L);
    }

    public synchronized void onSuccess(long durationNanos) {
        recordOutcome(false, isSlow(durationNanos));
    }

    public synchronized void onFailure() {
        onFailure(0L);
    }

    public synchronized void onFailure(long durationNanos) {
        recordOutcome(true, isSlow(durationNanos));
    }

    /** 协商失败、限流等不代表业务实例故障的结果不计入窗口。 */
    public synchronized void onIgnored() {
        if (state == State.HALF_OPEN && halfOpenInFlight > 0) {
            halfOpenInFlight--;
        }
    }

    public synchronized State state() {
        if (state == State.OPEN
                && nanoTime.getAsLong() - openedAtNanos >= openDurationNanos) {
            return State.HALF_OPEN;
        }
        return state;
    }

    public synchronized double failureRate() {
        return recordedCalls == 0
                ? 0D
                : recordedFailures * 100D / recordedCalls;
    }

    public synchronized double slowCallRate() {
        return recordedCalls == 0
                ? 0D
                : recordedSlowCalls * 100D / recordedCalls;
    }

    public synchronized void reset() {
        closeCircuit();
    }

    boolean matches(int expectedWindowSize,
                    int expectedMinimumCalls,
                    double expectedFailureRateThreshold,
                    long expectedSlowCallDurationThresholdMillis,
                    double expectedSlowCallRateThreshold,
                    long expectedOpenDurationMillis,
                    int expectedHalfOpenPermittedCalls) {
        long expectedSlowNanos = expectedSlowCallDurationThresholdMillis > 0L
                ? multiplyMillisToNanos(expectedSlowCallDurationThresholdMillis)
                : 0L;
        double expectedSlowRate = expectedSlowCallDurationThresholdMillis > 0L
                ? expectedSlowCallRateThreshold
                : 0D;
        return windowSize == expectedWindowSize
                && minimumCalls == expectedMinimumCalls
                && Double.compare(failureRateThreshold, expectedFailureRateThreshold) == 0
                && slowCallDurationThresholdNanos == expectedSlowNanos
                && Double.compare(slowCallRateThreshold, expectedSlowRate) == 0
                && openDurationNanos == multiplyMillisToNanos(expectedOpenDurationMillis)
                && halfOpenPermittedCalls == expectedHalfOpenPermittedCalls;
    }

    private void recordOutcome(boolean failed, boolean slow) {
        if (state == State.HALF_OPEN) {
            recordHalfOpenCall(failed, slow);
            return;
        }
        if (state == State.CLOSED) {
            recordClosedCall(failed, slow);
        }
    }

    private void recordHalfOpenCall(boolean failed, boolean slow) {
        if (halfOpenInFlight > 0) {
            halfOpenInFlight--;
        }
        halfOpenCompleted++;
        if (failed) {
            halfOpenFailures++;
        }
        if (slow) {
            halfOpenSlowCalls++;
        }

        // 即使剩余探测全部快速成功，若当前已必然触发失败率或慢调用率阈值，提前短路重回 OPEN。
        if (exceedsThreshold(halfOpenFailures, halfOpenSlowCalls, halfOpenPermittedCalls)) {
            openCircuit();
            return;
        }
        if (halfOpenCompleted >= halfOpenPermittedCalls) {
            if (exceedsThreshold(halfOpenFailures, halfOpenSlowCalls, halfOpenCompleted)) {
                openCircuit();
            } else {
                closeCircuit();
            }
        }
    }

    private void recordClosedCall(boolean failed, boolean slow) {
        if (recordedCalls == windowSize) {
            byte evicted = outcomeWindow[windowIndex];
            if ((evicted & BIT_FAILED) != 0) {
                recordedFailures--;
            }
            if ((evicted & BIT_SLOW) != 0) {
                recordedSlowCalls--;
            }
        } else {
            recordedCalls++;
        }

        byte outcome = 0;
        if (failed) {
            outcome |= BIT_FAILED;
            recordedFailures++;
        }
        if (slow) {
            outcome |= BIT_SLOW;
            recordedSlowCalls++;
        }
        outcomeWindow[windowIndex] = outcome;
        windowIndex = (windowIndex + 1) % windowSize;

        if (recordedCalls >= minimumCalls
                && exceedsThreshold(recordedFailures, recordedSlowCalls, recordedCalls)) {
            openCircuit();
        }
    }

    private boolean exceedsThreshold(int failures, int slowCalls, int totalCalls) {
        if (totalCalls <= 0) {
            return false;
        }
        double failurePercent = failures * 100D / totalCalls;
        if (failurePercent >= failureRateThreshold) {
            return true;
        }
        if (isSlowCallDetectionEnabled()) {
            double slowPercent = slowCalls * 100D / totalCalls;
            return slowPercent >= slowCallRateThreshold;
        }
        return false;
    }

    private boolean isSlowCallDetectionEnabled() {
        return slowCallDurationThresholdNanos > 0L;
    }

    private boolean isSlow(long durationNanos) {
        return isSlowCallDetectionEnabled() && durationNanos >= slowCallDurationThresholdNanos;
    }

    private void openCircuit() {
        state = State.OPEN;
        openedAtNanos = nanoTime.getAsLong();
        resetHalfOpenCounters();
    }

    private void closeCircuit() {
        state = State.CLOSED;
        windowIndex = 0;
        recordedCalls = 0;
        recordedFailures = 0;
        recordedSlowCalls = 0;
        resetHalfOpenCounters();
        java.util.Arrays.fill(outcomeWindow, (byte) 0);
    }

    private void resetHalfOpenCounters() {
        halfOpenInFlight = 0;
        halfOpenCompleted = 0;
        halfOpenFailures = 0;
        halfOpenSlowCalls = 0;
    }

    private static long multiplyMillisToNanos(long millis) {
        return millis > Long.MAX_VALUE / 1_000_000L
                ? Long.MAX_VALUE
                : millis * 1_000_000L;
    }
}
