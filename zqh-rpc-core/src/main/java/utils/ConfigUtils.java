package utils;

import cn.hutool.core.util.StrUtil;
import cn.hutool.setting.dialect.Props;

/**
 * 配置工具类
 */
public class ConfigUtils {

    /**
     * 加载配置对象
     *
     * @param tClass 配置类
     * @param prefix 前缀，如 "rpc"
     * @param <T>    类型
     * @return 配置对象
     */
    public static <T> T loadConfig(Class<T> tClass, String prefix) {
        return loadConfig(tClass, prefix, "");
    }

    /**
     * 加载配置对象，支持区分环境并返回当前文件的独立快照。
     *
     * @param tClass      配置类
     * @param prefix      前缀
     * @param environment 环境标识，如 "dev"，对应 application-dev.properties
     * @param <T>         类型
     * @return 当前配置文件映射得到的配置对象
     */
    public static <T> T loadConfig(Class<T> tClass, String prefix, String environment) {
        StringBuilder configFileBuilder = new StringBuilder("application");
        if (StrUtil.isNotBlank(environment)) {
            configFileBuilder.append("-").append(environment);
        }
        configFileBuilder.append(".properties");

        // 每次由配置监听线程创建快照，避免 Props.autoLoad 的异步文件
        // 监听延迟导致发布旧配置。RPC 请求热路径只读取 RpcApplication
        // 中的 volatile 快照，不会在每次请求中重新解析文件。
        Props props = new Props(configFileBuilder.toString());
        return props.toBean(tClass, prefix);
    }
}
