package config;

import constant.RpcConstant;
import lombok.extern.slf4j.Slf4j;
import lifecycle.ProviderShutdownManager;
import registry.Registry;
import registry.RegistryFactory;
import utils.ConfigUtils;


/**
 * RPC 框架应用
 * 相当于 holder，存放了项目全局用到的变量。双检锁单例模式实现
 */
@Slf4j
public class RpcApplication {

    private static volatile RpcConfig rpcConfig;

    /**
     * 框架初始化，支持传入自定义配置
     *
     * @param newRpcConfig
     */
    public static void init(RpcConfig newRpcConfig) {
        rpcConfig = newRpcConfig;
        log.info("rpc自定义的配置读取, config = {}", newRpcConfig.toString());
        // 注册中心初始化
        RegistryConfig registryConfig = rpcConfig.getRegistryConfig();
        Registry registry = RegistryFactory.getInstance(registryConfig.getRegistry());
        registry.init(registryConfig);
        log.info("开始初始化注册中心, config = {}", registryConfig);
        ConfigChangeWatcher.setRegistry(registry);
        ProviderShutdownManager.getInstance().installShutdownHook();

        // 启动配置监听与热应用
        ConfigChangeWatcher.start();
        System.out.println("监听注配置是否变化");

    }

    /**
     * 仅安装本地配置，不初始化注册中心和配置监听。
     *
     * <p>适用于直连示例和测试。生产者如果通过注册中心发布服务，
     * 应继续使用 {@link #init(RpcConfig)}。</p>
     */
    public static void initLocal(RpcConfig newRpcConfig) {
        if (newRpcConfig == null) {
            throw new IllegalArgumentException("RPC 本地配置不能为 null");
        }
        rpcConfig = newRpcConfig;
        log.info("RPC 本地直连配置已加载, address={}:{}",
                newRpcConfig.getServerHost(), newRpcConfig.getServerPort());
    }


    /**
     * 初始化
     */
    public static void init() {
        RpcConfig newRpcConfig;
        try {
            // 加载用户的自定义配置，前缀是rpc
            newRpcConfig = ConfigUtils.loadConfig(RpcConfig.class, RpcConstant.DEFAULT_CONFIG_PREFIX);
        } catch (Exception e) {
            // 配置加载失败，使用默认值
            newRpcConfig = new RpcConfig();
        }
        init(newRpcConfig);
    }

    /**
     * 获取配置
     *
     * @return
     */
    public static RpcConfig getRpcConfig() {
        if (rpcConfig == null) {
            synchronized (RpcApplication.class) {
                if (rpcConfig == null) {
                    init();
                }
            }
        }
        return rpcConfig;
    }

    /**
     * 由配置监听线程原子替换快照，请求热路径只做 volatile 读取。
     */
    static void replaceConfig(RpcConfig latest) {
        if (latest != null) {
            rpcConfig = latest;
        }
    }

}
