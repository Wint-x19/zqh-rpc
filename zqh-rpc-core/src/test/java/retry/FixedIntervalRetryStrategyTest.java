package retry;

import backpressure.IoBackpressureException;
import lifecycle.ServerDrainingException;
import org.junit.Assert;
import org.junit.Test;
import protocol.ProtocolNegotiationException;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

public class FixedIntervalRetryStrategyTest {

    @Test
    public void shouldNotRetryNegotiationFailureOnSameInstance() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        try {
            new FixedIntervalRetryStrategy().doRetry(() -> {
                attempts.incrementAndGet();
                throw new ProtocolNegotiationException("握手失败");
            });
            Assert.fail("协商失败必须向上传播");
        } catch (ExecutionException expected) {
            Assert.assertTrue(ProtocolNegotiationException.isCausedBy(expected));
        }
        Assert.assertEquals(1, attempts.get());
    }

    @Test
    public void shouldNotRetryIoBackpressureOnSameInstance() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        try {
            new FixedIntervalRetryStrategy().doRetry(() -> {
                attempts.incrementAndGet();
                throw new IoBackpressureException("写队列已满");
            });
            Assert.fail("IO 背压不应在同一实例重试");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof IoBackpressureException);
        }
        Assert.assertEquals(1, attempts.get());
    }

    @Test
    public void shouldNotRetryDrainingInstance() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        try {
            new FixedIntervalRetryStrategy().doRetry(() -> {
                attempts.incrementAndGet();
                throw new ServerDrainingException("实例正在下线");
            });
            Assert.fail("正在下线的实例不应原地重试");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof ServerDrainingException);
        }
        Assert.assertEquals(1, attempts.get());
    }
}
