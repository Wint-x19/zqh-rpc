package config;

import loadbalance.LoadBalancerKeys;
import lombok.Data;
import retry.RetryStrategyKeys;
import tolerant.TolerantStrategyFactory;
import tolerant.TolerantStrategyKeys;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * RPC 框架配置
 */
@Data
public class RpcConfig {

    /**
     * 名称
     */
    private String name = "zqh-rpc";

    /**
     * 版本号
     */
    private String version = "1.0";

    /**
     * 服务器主机名
     */
    private String serverHost = "localhost";

    /**
     * 服务器端口号
     */
    private Integer serverPort = 8080;

    /**
     * 注册中心配置
     */
    private RegistryConfig registryConfig = new RegistryConfig();
    /**
     * 模拟mock
     */
    private boolean mock = false;
    /**
     * 序列化配置
     */
    private String serializer = "jdk";
    /**
     * 本节点支持的序列化方式。消费端按此顺序选择，serializer 作为第一优先级。
     */
    private List<String> supportedSerializers = new ArrayList<>(Arrays.asList("jdk", "json", "kryo", "hessian"));
    /**
     * 本节点支持的线协议版本集合（当前固定支持版本 1）。
     */
    private List<Byte> supportedProtocolVersions = new ArrayList<>(Collections.singletonList((byte) 1));
    /**
     * 服务端业务执行线程池大小；0 表示直接在 Vert.x EventLoop 线程执行以保持极限低延迟，
     * 大于 0 时将业务方法投递到有界工作线程池执行以隔离阻塞 IO。
     */
    private int serverWorkerThreads = 0;
    /**
     * 服务端业务执行线程池等待队列容量（仅在 serverWorkerThreads > 0 时生效）。
     */
    private int serverWorkerQueueCapacity = 1024;
    /**
     * RPC 请求等待超时时间。
     */
    private long requestTimeoutMillis = 5000L;
    /**
     * TCP 连接能力协商超时时间。
     */
    private long negotiationTimeoutMillis = 3000L;
    /** 是否启用基于 Vert.x/Netty 写缓冲水位的连接级背压。 */
    private boolean ioBackpressureEnabled = true;
    /** 消费端单条 TCP 连接的写缓冲高水位；低水位固定为该值的一半。 */
    private int clientWriteQueueHighWaterMarkBytes = 1024 * 1024;
    /** 提供端单条 TCP 连接的写缓冲高水位；低水位固定为该值的一半。 */
    private int serverWriteQueueHighWaterMarkBytes = 1024 * 1024;
    /** 是否启用提供者四阶段优雅下线。 */
    private boolean gracefulShutdownEnabled = true;
    /** 从注册中心摘除实例后等待消费者缓存收敛的冷静期。 */
    private long gracefulShutdownQuietPeriodMillis = 3000L;
    /** 第三阶段等待在途请求归零的最大时长。 */
    private long gracefulShutdownDrainTimeoutMillis = 15_000L;
    /** 第四阶段关闭连接和 EventLoop 的最大等待时长。 */
    private long gracefulShutdownResourceTimeoutMillis = 5000L;
    /** 是否开启消费端方法级令牌桶限流。 */
    private boolean clientRateLimitEnabled = true;
    /** 消费端令牌桶容量，决定允许的瞬时突发量。 */
    private long clientRateLimitCapacity = 1000L;
    /** 消费端每秒补充令牌数。 */
    private double clientRateLimitTokensPerSecond = 1000D;
    /** 是否开启提供端方法级令牌桶限流。 */
    private boolean serverRateLimitEnabled = true;
    /** 提供端令牌桶容量。 */
    private long serverRateLimitCapacity = 1000L;
    /** 提供端每秒补充令牌数。 */
    private double serverRateLimitTokensPerSecond = 1000D;
    /** 是否开启消费端实例级熔断。 */
    private boolean circuitBreakerEnabled = true;
    /** 熔断失败率统计窗口。 */
    private int circuitBreakerWindowSize = 20;
    /** 达到该调用数后才计算失败率。 */
    private int circuitBreakerMinimumCalls = 10;
    /** 触发熔断的失败率百分比。 */
    private double circuitBreakerFailureRateThreshold = 50D;
    /** 慢调用耗时阈值（毫秒）；耗时 >= 该值视为慢调用，<= 0 表示关闭慢调用比例熔断。 */
    private long circuitBreakerSlowCallDurationThresholdMillis = 2000L;
    /** 触发熔断的慢调用比例百分比 (0, 100]，仅在慢调用耗时阈值 > 0 时生效。 */
    private double circuitBreakerSlowCallRateThreshold = 50D;
    /** OPEN 状态保持时间。 */
    private long circuitBreakerOpenDurationMillis = 10_000L;
    /** HALF_OPEN 状态允许的并发探测数。 */
    private int circuitBreakerHalfOpenPermittedCalls = 1;
    /**
     * 轮询次数
     */
    private String loadBalancer = LoadBalancerKeys.ROUND_ROBIN;
    /**
     * 重试策略
     */
    private String retryStrategy = RetryStrategyKeys.NO;
    /**
     * 容错机制
     */
    private String tolerantStrategy = TolerantStrategyKeys.FAIL_FAST;
}
