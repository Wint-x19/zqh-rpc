package utils;

import cn.hutool.core.io.FileUtil;
import cn.hutool.core.util.CharsetUtil;
import cn.hutool.core.thread.ThreadUtil;
import config.RpcConfig;
import org.junit.Assert;
import org.junit.Test;

/**
 * 演示“热读取”：修改 application.properties 后，下一次获取能读到最新配置。
 * 该测试在工作目录下创建并修改 application.properties 文件，避免依赖 classpath 资源复制。
 */
public class ConfigHotReadTest {

    @Test
    public void hotReadUpdatesOnFileChange() {
        String path = "application.properties";

        // 初始配置写入
        String initial = String.join("\n",
                "rpc.name=zqh-rpc",
                "rpc.version=1.0",
                "rpc.serverHost=localhost",
                "rpc.serverPort=8001",
                "rpc.serializer=jdk",
                "rpc.loadBalancer=roundRobin",
                "rpc.retryStrategy=no",
                "rpc.tolerantStrategy=failFast",
                "rpc.registryConfig.registry=etcd",
                "rpc.registryConfig.address=http://localhost:2379",
                "rpc.registryConfig.timeout=10000"
        );
        FileUtil.writeString(initial, path, CharsetUtil.CHARSET_UTF_8);

        // 首次读取
        RpcConfig cfg1 = ConfigUtils.loadConfig(RpcConfig.class, "rpc");
        Assert.assertEquals(Integer.valueOf(8001), cfg1.getServerPort());
        Assert.assertEquals("jdk", cfg1.getSerializer());

        // 修改配置（端口改为 8002，序列化改为 hessian）
        String updated = String.join("\n",
                "rpc.name=zqh-rpc",
                "rpc.version=1.0",
                "rpc.serverHost=localhost",
                "rpc.serverPort=8002",
                "rpc.serializer=hessian",
                "rpc.loadBalancer=roundRobin",
                "rpc.retryStrategy=no",
                "rpc.tolerantStrategy=failFast",
                "rpc.registryConfig.registry=etcd",
                "rpc.registryConfig.address=http://localhost:2379",
                "rpc.registryConfig.timeout=10000"
        );
        FileUtil.writeString(updated, path, CharsetUtil.CHARSET_UTF_8);

        // 等待文件监听触发和内容刷新
        ThreadUtil.sleep(1200);

        // 再次读取应为最新值
        RpcConfig cfg2 = ConfigUtils.loadConfig(RpcConfig.class, "rpc");
        Assert.assertEquals(Integer.valueOf(8002), cfg2.getServerPort());
        Assert.assertEquals("hessian", cfg2.getSerializer());

        // 清理
        FileUtil.del(path);
    }
}