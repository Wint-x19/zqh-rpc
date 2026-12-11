package filter.provider;

import config.RpcApplication;
import config.RpcConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicInteger;

public class ProviderFilterPipelineTest {

    @Before
    public void setUp() throws Exception {
        RpcConfig config = new RpcConfig();
        config.setServerRateLimitCapacity(1L);
        config.setServerRateLimitTokensPerSecond(0.0001D);
        Field configField = RpcApplication.class.getDeclaredField("rpcConfig");
        configField.setAccessible(true);
        configField.set(null, config);
        RateLimiterManager.clear();
    }

    @After
    public void tearDown() {
        RateLimiterManager.clear();
    }

    @Test
    public void serverRateLimitShouldRunBeforeBusinessMethod() throws Exception {
        ProviderFilterContext context = new ProviderFilterContext(
                "test.EchoService", "echo", 1L, 0L);
        AtomicInteger invocations = new AtomicInteger();

        Object first = ProviderFilterPipeline.invoke(context, ignored -> {
            invocations.incrementAndGet();
            return "ok";
        });
        Assert.assertEquals("ok", first);

        try {
            ProviderFilterPipeline.invoke(context, ignored -> {
                invocations.incrementAndGet();
                return "unexpected";
            });
            Assert.fail("第二个请求应在业务方法前被限流");
        } catch (RateLimitExceededException expected) {
            Assert.assertEquals(1, invocations.get());
        }
    }
}
