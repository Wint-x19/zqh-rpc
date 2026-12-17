package model;


import cn.hutool.core.util.StrUtil;
import lombok.Data;

import java.util.ArrayList;
import java.util.List;

/**
 * 服务元信息（注册信息）
 */
@Data
public class ServiceMetaInfo {

    /**
     * 服务名称
     */
    private String serviceName;

    /**
     * 服务版本号
     */
    private String serviceVersion = "1.0";

    /**
     * 服务域名
     */
    private String serviceHost;

    /**
     * 服务端口号
     */
    private Integer servicePort;

    /**
     * 服务分组（暂未实现）
     */
    private String serviceGroup = "default";

    /**
     * 服务提供者支持的序列化方式，用于消费端路由前的能力筛选。
     */
    private List<String> supportedSerializers = new ArrayList<>();

    /**
     * 服务提供者支持的协议版本。
     */
    private List<Byte> supportedProtocolVersions = new ArrayList<>();

    /**
     * 实例支持的调用模式能力标识，例如 wheel-rpc-java / wheel-rpc-protobuf。
     */
    private List<String> supportedWireProtocols = new ArrayList<>();

    /**
     * 契约类型，例如 java / protobuf。
     */
    private List<String> supportedSchemas = new ArrayList<>();

    /**
     * Protobuf Schema 的业务版本。
     */
    private List<String> supportedSchemaVersions = new ArrayList<>();

    /**
     * 请求体编码，例如 protobuf-binary。
     */
    private List<String> supportedPayloadCodecs = new ArrayList<>();

    /**
     * 获取服务键名
     *
     * @return
     */
    public String getServiceKey() {
        // 后续可扩展服务分组
        // return String.format("%s:%s:%s", serviceName, serviceVersion, serviceGroup);
        return String.format("%s:%s", serviceName, serviceVersion);
    }

    /**
     * 获取服务注册节点键名
     *
     * @return
     */
    public String getServiceNodeKey() {
        return String.format("%s/%s:%s", getServiceKey(), serviceHost, servicePort);
    }

    /**
     * 获取完整服务地址
     *
     * @return
     */
    public String getServiceAddress() {
        if (!StrUtil.contains(serviceHost, "http")) {
            return String.format("http://%s:%s", serviceHost, servicePort);
        }
        return String.format("%s:%s", serviceHost, servicePort);
    }


}
