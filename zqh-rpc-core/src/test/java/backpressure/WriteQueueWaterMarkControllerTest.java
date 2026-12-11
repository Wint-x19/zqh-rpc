package backpressure;

import org.junit.Assert;
import org.junit.Test;

public class WriteQueueWaterMarkControllerTest {

    @Test
    public void shouldPauseAtHighWaterMarkAndResumeOnDrain() {
        FakeTransport transport = new FakeTransport();
        WriteQueueWaterMarkController controller =
                new WriteQueueWaterMarkController(transport, true, 1024, true);

        Assert.assertEquals(1024, transport.maxSize);
        Assert.assertNotNull(transport.drainHandler);

        transport.full = true;
        controller.afterWrite();
        controller.afterWrite();

        Assert.assertTrue(controller.areReadsPaused());
        Assert.assertEquals(1, transport.pauseCount);

        transport.full = false;
        transport.fireDrain();

        Assert.assertFalse(controller.areReadsPaused());
        Assert.assertEquals(1, transport.resumeCount);
    }

    @Test
    public void shouldRejectClientWriteWithoutPausingReads() {
        FakeTransport transport = new FakeTransport();
        WriteQueueWaterMarkController controller =
                new WriteQueueWaterMarkController(transport, true, 2048, false);
        transport.full = true;

        try {
            controller.ensureWritable("127.0.0.1:8080");
            Assert.fail("达到高水位时客户端必须快速失败");
        } catch (IoBackpressureException expected) {
            Assert.assertTrue(expected.getMessage().contains("127.0.0.1:8080"));
        }
        controller.afterWrite();
        Assert.assertEquals(0, transport.pauseCount);
    }

    @Test
    public void shouldRecoverIfQueueDrainsDuringPauseRace() {
        FakeTransport transport = new FakeTransport();
        transport.full = true;
        transport.clearFullOnPause = true;
        WriteQueueWaterMarkController controller =
                new WriteQueueWaterMarkController(transport, true, 4096, true);

        controller.afterWrite();

        Assert.assertFalse(controller.areReadsPaused());
        Assert.assertEquals(1, transport.pauseCount);
        Assert.assertEquals(1, transport.resumeCount);
    }

    @Test
    public void shouldBeNoOpWhenDisabled() {
        FakeTransport transport = new FakeTransport();
        transport.full = true;
        WriteQueueWaterMarkController controller =
                new WriteQueueWaterMarkController(transport, false, 0, true);

        controller.ensureWritable("disabled");
        controller.afterWrite();

        Assert.assertEquals(0, transport.maxSize);
        Assert.assertNull(transport.drainHandler);
        Assert.assertEquals(0, transport.pauseCount);
    }

    private static final class FakeTransport
            implements WriteQueueWaterMarkController.Transport {
        private int maxSize;
        private boolean full;
        private boolean clearFullOnPause;
        private int pauseCount;
        private int resumeCount;
        private Runnable drainHandler;

        @Override
        public void setWriteQueueMaxSize(int maxSize) {
            this.maxSize = maxSize;
        }

        @Override
        public boolean writeQueueFull() {
            return full;
        }

        @Override
        public void drainHandler(Runnable handler) {
            this.drainHandler = handler;
        }

        @Override
        public void pauseReads() {
            pauseCount++;
            if (clearFullOnPause) {
                full = false;
            }
        }

        @Override
        public void resumeReads() {
            resumeCount++;
        }

        private void fireDrain() {
            drainHandler.run();
        }
    }
}
