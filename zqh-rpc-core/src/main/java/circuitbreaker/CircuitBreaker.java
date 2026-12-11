package circuitbreaker;

import java.util.function.LongSupplier;

/**
 * 基于最近 N 次调用失败率的实例级熔断器。
 * CLOSED 达到失败率阈值后转 OPEN，等待后转 HALF_OPEN 进行有界探测。
 */
public final class CircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private final int windowSize;
    private final int minimumCalls;
    private final double failureRateThreshold;
    private final long openDurationNanos;
    private final int halfOpenPermittedCalls;
    private final LongSupplier nanoTime;
    private final boolean[] failureWindow;

    private State state = State.CLOSED;
    private int windowIndex;
    private int recordedCalls;
    private int recordedFailures;
    private long openedAtNanos;
    private int halfOpenInFlight;
    private int halfOpenSuccesses;

    public CircuitBreaker(int windowSize,
                          int minimumCalls,
                          double failureRateThreshold,
                          long openDurationMillis,
                          int halfOpenPermittedCalls) {
        this(windowSize, minimumCalls, failureRateThreshold, openDurationMillis,
                halfOpenPermittedCalls, System::nanoTime);
    }

    CircuitBreaker(int windowSize,
                   int minimumCalls,
                   double failureRateThreshold,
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
        if (openDurationMillis <= 0L || halfOpenPermittedCalls <= 0 || nanoTime == null) {
            throw new IllegalArgumentException("熔断等待时间和半开探测数必须大于 0");
        }
        this.windowSize = windowSize;
        this.minimumCalls = minimumCalls;
        this.failureRateThreshold = failureRateThreshold;
        this.openDurationNanos = multiplyMillisToNanos(openDurationMillis);
        this.halfOpenPermittedCalls = halfOpenPermittedCalls;
        this.nanoTime = nanoTime;
        this.failureWindow = new boolean[windowSize];
    }

    public synchronized boolean tryAcquirePermission() {
        if (state == State.OPEN) {
            long elapsed = nanoTime.getAsLong() - openedAtNanos;
            if (elapsed < openDurationNanos) {
                return false;
            }
            state = State.HALF_OPEN;
            halfOpenInFlight = 0;
            halfOpenSuccesses = 0;
        }
        if (state == State.HALF_OPEN) {
            if (halfOpenInFlight >= halfOpenPermittedCalls) {
                return false;
            }
            halfOpenInFlight++;
        }
        return true;
    }

    public synchronized void onSuccess() {
        if (state == State.HALF_OPEN) {
            if (halfOpenInFlight > 0) {
                halfOpenInFlight--;
            }
            halfOpenSuccesses++;
            if (halfOpenSuccesses >= halfOpenPermittedCalls) {
                closeCircuit();
            }
            return;
        }
        if (state == State.CLOSED) {
            recordClosedCall(false);
        }
    }

    public synchronized void onFailure() {
        if (state == State.HALF_OPEN) {
            if (halfOpenInFlight > 0) {
                halfOpenInFlight--;
            }
            openCircuit();
            return;
        }
        if (state == State.CLOSED) {
            recordClosedCall(true);
        }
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

    public synchronized void reset() {
        closeCircuit();
    }

    boolean matches(int expectedWindowSize,
                    int expectedMinimumCalls,
                    double expectedFailureRateThreshold,
                    long expectedOpenDurationMillis,
                    int expectedHalfOpenPermittedCalls) {
        return windowSize == expectedWindowSize
                && minimumCalls == expectedMinimumCalls
                && Double.compare(failureRateThreshold, expectedFailureRateThreshold) == 0
                && openDurationNanos == multiplyMillisToNanos(expectedOpenDurationMillis)
                && halfOpenPermittedCalls == expectedHalfOpenPermittedCalls;
    }

    private void recordClosedCall(boolean failed) {
        if (recordedCalls == windowSize) {
            if (failureWindow[windowIndex]) {
                recordedFailures--;
            }
        } else {
            recordedCalls++;
        }
        failureWindow[windowIndex] = failed;
        if (failed) {
            recordedFailures++;
        }
        windowIndex = (windowIndex + 1) % windowSize;

        if (recordedCalls >= minimumCalls && failureRate() >= failureRateThreshold) {
            openCircuit();
        }
    }

    private void openCircuit() {
        state = State.OPEN;
        openedAtNanos = nanoTime.getAsLong();
        halfOpenInFlight = 0;
        halfOpenSuccesses = 0;
    }

    private void closeCircuit() {
        state = State.CLOSED;
        windowIndex = 0;
        recordedCalls = 0;
        recordedFailures = 0;
        halfOpenInFlight = 0;
        halfOpenSuccesses = 0;
        java.util.Arrays.fill(failureWindow, false);
    }

    private static long multiplyMillisToNanos(long millis) {
        return millis > Long.MAX_VALUE / 1_000_000L
                ? Long.MAX_VALUE
                : millis * 1_000_000L;
    }
}
