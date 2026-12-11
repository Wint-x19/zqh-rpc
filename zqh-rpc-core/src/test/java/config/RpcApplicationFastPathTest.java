package config;

import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;

public class RpcApplicationFastPathTest {

    @Test
    public void getConfigShouldReturnPublishedSnapshotWithoutRemapping() throws Exception {
        Field field = RpcApplication.class.getDeclaredField("rpcConfig");
        field.setAccessible(true);
        Object previous = field.get(null);
        RpcConfig snapshot = new RpcConfig();
        snapshot.setServerPort(19090);
        try {
            RpcApplication.replaceConfig(snapshot);
            Assert.assertSame(snapshot, RpcApplication.getRpcConfig());
            Assert.assertEquals(Integer.valueOf(19090),
                    RpcApplication.getRpcConfig().getServerPort());
        } finally {
            field.set(null, previous);
        }
    }
}
