package lifecycle;

import config.RegistryConfig;
import model.ServiceMetaInfo;
import org.junit.Assert;
import org.junit.Test;
import registry.Registry;
import server.VertxTcpServer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ProviderShutdownManagerTest {

    @Test
    public void shouldExecuteFourPhasesInOrder() {
        List<String> events = new ArrayList<>();
        RecordingShutdownManager manager = new RecordingShutdownManager(events);
        manager.setRegistry(new RecordingRegistry(events));
        manager.setServer(new RecordingServer(events, true));
        manager.trackRegisteredService(service());

        ProviderShutdownManager.ShutdownReport report = manager.shutdown(20L, 100L, 100L);

        Assert.assertEquals(java.util.Arrays.asList(
                "unregister", "quiet", "begin-draining", "await-drained",
                "stop-resources", "destroy-registry"), events);
        Assert.assertTrue(report.isSuccessful());
        Assert.assertEquals(ProviderShutdownManager.Phase.TERMINATED, manager.getPhase());
        Assert.assertEquals(0, manager.getTrackedServiceCount());
    }

    @Test
    public void shouldForceCloseAfterDrainTimeout() {
        List<String> events = new ArrayList<>();
        RecordingShutdownManager manager = new RecordingShutdownManager(events);
        manager.setRegistry(new RecordingRegistry(events));
        manager.setServer(new RecordingServer(events, false));
        manager.trackRegisteredService(service());

        ProviderShutdownManager.ShutdownReport report = manager.shutdown(0L, 1L, 100L);

        Assert.assertFalse(report.isDrained());
        Assert.assertTrue(report.isResourcesClosed());
        Assert.assertFalse(report.getErrors().isEmpty());
        Assert.assertTrue(events.contains("stop-resources"));
        Assert.assertTrue(events.contains("destroy-registry"));
    }

    @Test
    public void shouldStillCloseResourcesWhenBeginDrainingFails() {
        List<String> events = new ArrayList<>();
        RecordingShutdownManager manager = new RecordingShutdownManager(events);
        manager.setRegistry(new RecordingRegistry(events));
        manager.setServer(new FailingDrainServer(events));
        manager.trackRegisteredService(service());

        ProviderShutdownManager.ShutdownReport report = manager.shutdown(0L, 100L, 100L);

        Assert.assertFalse(report.isDrained());
        Assert.assertTrue(report.isResourcesClosed());
        Assert.assertTrue(events.contains("stop-resources"));
        Assert.assertTrue(events.contains("destroy-registry"));
        Assert.assertTrue(report.getErrors().get(0).contains("排空在途请求失败"));
    }

    private ServiceMetaInfo service() {
        ServiceMetaInfo service = new ServiceMetaInfo();
        service.setServiceName("test.EchoService");
        service.setServiceHost("127.0.0.1");
        service.setServicePort(8080);
        return service;
    }

    private static final class RecordingShutdownManager extends ProviderShutdownManager {
        private final List<String> events;

        private RecordingShutdownManager(List<String> events) {
            this.events = events;
        }

        @Override
        protected void sleep(long millis) {
            if (millis > 0L) {
                events.add("quiet");
            }
        }
    }

    private static final class RecordingServer extends VertxTcpServer {
        private final List<String> events;
        private final boolean drained;

        private RecordingServer(List<String> events, boolean drained) {
            this.events = events;
            this.drained = drained;
        }

        @Override
        public void beginDraining() {
            events.add("begin-draining");
        }

        @Override
        public boolean awaitInFlightRequests(long timeoutMillis) {
            events.add("await-drained");
            return drained;
        }

        @Override
        public long getInFlightRequestCount() {
            return drained ? 0L : 1L;
        }

        @Override
        public boolean stop(long timeoutMillis) {
            events.add("stop-resources");
            return true;
        }
    }

    private static final class RecordingRegistry implements Registry {
        private final List<String> events;

        private RecordingRegistry(List<String> events) {
            this.events = events;
        }

        @Override
        public void init(RegistryConfig registryConfig) {
        }

        @Override
        public void register(ServiceMetaInfo serviceMetaInfo) {
        }

        @Override
        public void unRegister(ServiceMetaInfo serviceMetaInfo) {
            events.add("unregister");
        }

        @Override
        public List<ServiceMetaInfo> serviceDiscovery(String serviceKey) {
            return Collections.emptyList();
        }

        @Override
        public void destroy() {
            events.add("destroy-registry");
        }

        @Override
        public void heartBeat() {
        }

        @Override
        public void watch(String serviceNodeKey) {
        }
    }

    private static final class FailingDrainServer extends VertxTcpServer {
        private final List<String> events;

        private FailingDrainServer(List<String> events) {
            this.events = events;
        }

        @Override
        public void beginDraining() {
            events.add("begin-draining");
            throw new IllegalStateException("drain failed");
        }

        @Override
        public boolean stop(long timeoutMillis) {
            events.add("stop-resources");
            return true;
        }
    }
}
