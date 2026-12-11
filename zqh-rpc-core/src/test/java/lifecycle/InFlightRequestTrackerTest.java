package lifecycle;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class InFlightRequestTrackerTest {

    @Test
    public void shouldRejectNewRequestsAndWaitForExistingRequest() throws Exception {
        InFlightRequestTracker tracker = new InFlightRequestTracker();
        Assert.assertTrue(tracker.tryAcquire());
        Assert.assertEquals(1L, tracker.getInFlightRequests());

        tracker.stopAcceptingRequests();
        Assert.assertFalse(tracker.tryAcquire());

        CompletableFuture<Boolean> drained = CompletableFuture.supplyAsync(() -> {
            try {
                return tracker.awaitDrained(1L, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return false;
            }
        });
        Assert.assertFalse(drained.isDone());
        tracker.release();

        Assert.assertTrue(drained.get(1L, TimeUnit.SECONDS));
        Assert.assertEquals(0L, tracker.getInFlightRequests());
    }

    @Test
    public void shouldReturnFalseWhenDrainTimesOut() throws Exception {
        InFlightRequestTracker tracker = new InFlightRequestTracker();
        Assert.assertTrue(tracker.tryAcquire());
        tracker.stopAcceptingRequests();

        Assert.assertFalse(tracker.awaitDrained(10L, TimeUnit.MILLISECONDS));
        tracker.release();
        Assert.assertTrue(tracker.awaitDrained(10L, TimeUnit.MILLISECONDS));
    }
}
