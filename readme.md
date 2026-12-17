# Wheel-RPC

Wheel-RPC 是一个基于 Java 与 Vert.x 实现的 RPC 框架，用于学习和验证
远程调用中的协议设计、服务注册发现、长连接复用、超时管理、限流熔断、
背压与优雅下线等核心机制。

![Wheel-RPC 技术架构](docs/images/wheel-rpc-architecture.png)

项目统一使用 **16 字节对齐线协议（版本号固定为 `1`，不兼容旧版 17 字节协议）**，在同一线协议下通过 `serializer/codec` 字段分发两条调用链路：

- **Java 动态代理链路（`serializer = 0..3`，注册能力标识 `wheel-rpc-java`）**：支持 JDK、Jackson、Kryo 和 Hessian 编码，提供动态代理和 `NEGOTIATE/NEGOTIATE_ACK` 连接能力协商。
- **Protobuf 跨语言链路（`serializer = 4`，注册能力标识 `wheel-rpc-protobuf`）**：基于 Protobuf IDL、固定 Protobuf Binary 编码与通用 Envelope，不在网络中传输 Java `Class<?>[]`、`Object[]` 或异常对象，已提供 Java 和 Python 调用示例。

> 项目当前定位为学习与工程验证。生产部署前仍需要补充身份认证、权限模型、
> 可观测性、多机压测、灾难演练和安全审计。

## 功能特性

- 自定义 16 字节对齐大端协议头（统一版本号 `1`），基于消息体长度字段处理 TCP 粘包和半包；读完 16B 头部、缓冲消息体前即校验魔数、版本、枚举、端点收发方向与长度上限。
- 两阶段解耦解码（先解 16B Header，按需解 Body）：服务端排空期回复 `SERVER_DRAINING`、连接能力不匹配回复 `BAD_REQUEST` 以及客户端丢弃已超时/未命中的孤儿响应均跳过 Body 反序列化。
- 基于 Vert.x 的统一 NIO TCP 传输引擎（`VertxTcpTransport`），两种调用模式共享单一 EventLoop、长连接池、连接复用、写队列背压和单连接请求多路复用。
- 使用 `requestId -> CompletableFuture` 关联并发请求与乱序响应。
- 基于哈希时间轮统一管理请求和握手超时，正常响应、写失败和断连时会
  及时取消任务并释放 Future 引用。
- 支持 Etcd 和 Nacos 服务注册发现、心跳续期、客户端缓存与变更监听。
- 提供轮询、随机、一致性哈希（FNV-1a 散列 + 160 虚拟节点 + 拓扑快照缓存）和最少活跃数优先（`leastActive`）负载均衡策略。
- 基于责任链构建统一的消费端和提供端过滤器（Java 代理与 Protobuf 共用同一套消费端 7 级管道），集成 Deadline、协议过滤、负载均衡、
  令牌桶限流、实例级熔断与幂等重试。
- 服务端缓存本地服务单例与反射 `Method` 元数据，并支持按需开启有界业务线程池（`rpc.serverWorkerThreads`，默认 `0` 保持 EventLoop 低延迟直跑）。
- 联动 Vert.x/Netty 写队列高低水位：客户端过载时快速失败，服务端过载时暂停读取，
  队列恢复后继续接收。
- 提供者采用四阶段优雅下线：注册中心摘流、冷静期、在途请求排空、资源关闭。
- 自定义 SPI 支持内置/自定义双目录加载与单例缓存，可扩展序列化器、负载均衡器、
  重试策略、容错策略和注册中心。
- 支持配置变更监听；请求热路径仅读取 volatile 配置快照，避免重复解析配置文件。

## 性能摘要

以下数据来自 Apple M2 8 核、16 GiB 内存、Temurin JDK 21、512 MiB JVM 堆的
单机 TCP 回环测试。业务方法为 128 B 字符串 Echo，每场景预热 2 秒、
测量 5 秒并重复 3 轮，吞吐采用三轮中位值。

| 调用链路/编码 | 并发度 | TCP 连接 | 中位 QPS | P99 | 失败数 |
|---|---:|---:|---:|---:|---:|
| Protobuf 跨语言链路 | 32 | 1 | 234,728 | 0.218 ms | 0 |
| Protobuf 跨语言链路 | 64 | 1 | 242,951 | 0.416 ms | 0 |
| Java 链路 · Kryo | 32 | 1 | 179,587 | 0.341 ms | 0 |
| Java 链路 · Jackson | 32 | 1 | 162,870 | 0.273 ms | 0 |
| Java 链路 · JDK | 32 | 1 | 62,821 | 0.690 ms | 0 |
| Java 链路 · Hessian | 32 | 1 | 46,306 | 0.949 ms | 0 |

统计窗口内共完成 17,124,899 次 RPC 调用，失败数为 0。此外：

- 20 万个长超时时间轮任务批量取消和清理耗时 13.472 ms，残留数为 0。
- 10,000 次发往 draining 旧实例的请求全部自动切换到健康实例，业务失败数为 0，
  换址链路 P99 为 1.359 ms。

完整基准测试代码见
[RpcPerformanceBenchmark.java](zqh-rpc-core/src/test/java/server/tcp/RpcPerformanceBenchmark.java)。该数据为本机回环历史基线，不等同于独立进程或跨机生产结果。

## 系统架构


> 架构图展示了注册发现与控制面、消费者责任链、Vert.x NIO 通信层、
> 自定义协议、服务提供者、SPI 扩展机制和四阶段优雅下线之间的关系。

### 调用流程

1. 提供者将服务地址和能力元数据注册到 Etcd 或 Nacos。
2. 消费者发现服务，先过滤协议、序列化器或 Schema 不兼容的实例，再进行负载均衡。
3. 两条链路共用 16B 线协议（`version = 1`）：Java 动态代理链路新建长连接时执行 `NEGOTIATE/NEGOTIATE_ACK` 固定二进制握手；Protobuf 跨语言链路固定使用 `codec = 4` 并校验消息头与 Schema。
4. 消费者为请求分配 `requestId`，将 Future 放入当前连接的 `pendingRequests`，并注册超时任务。
5. 提供者先解析 16B Header（排空期或能力不匹配时直接零反序列化返回 `SERVER_DRAINING` / `BAD_REQUEST`），再按 `serializer/codec` 解码消息体，经提供端过滤器链后调用 Java 实现或 Protobuf Handler。
6. 消费者先解析 16B Header 用 `requestId` 取出 `pendingRequests` 中的 Future（未命中则直接丢弃，跳过 Body 反序列化），命中后解码 Body、完成请求并取消时间轮任务。

## 模块说明

| 模块 | 职责 |
|---|---|
| `zqh-rpc-core` | TCP 通信、协议编解码、动态代理、注册发现、过滤器、时间轮和容错机制 |
| `zqh-rpc-protocol` | 跨语言 Protobuf Envelope IDL（`wheel_rpc.proto`）及生成代码 |
| `zqh-rpc-spring-starter` | `@EnableRpc`、`@RpcService`、`@RpcReference` 与 Spring 生命周期集成 |
| `zqh-rpc-easy` | 使用 HTTP/JDK 序列化的最小学习版本 |
| `example-common` | Java 服务接口、数据类型与业务 Protobuf IDL |
| `example-provider` | 普通 Java 和 Protobuf 服务提供者示例 |
| `example-consumer` | Java 动态代理与 Protobuf 消费者示例 |
| `example-python-consumer` | 与 Java 16B 线协议兼容的 Python Protobuf 消费者 |
| `example-springboot-provider` | Spring Boot 提供者示例 |
| `example-springboot-consumer` | Spring Boot 消费者示例 |

## 快速开始

### 1. 环境要求

- JDK 17 或更高版本；项目已使用 JDK 21 验证。
- Maven 3.8 或更高版本。
- Docker 仅在运行注册中心完整示例时需要。
- Python 3.9+ 仅在运行 Python 跨语言示例时需要。

Spring Boot 3 需要 JDK 17，因此虽然核心模块的编译目标为 Java 8，
仍建议整个项目统一使用 JDK 17 或 JDK 21。先确认环境：

```bash
java -version
mvn -version
```

### 2. 获取与构建

```bash
git clone https://gitee.com/zqh_hdu/zqh-rpc.git
cd zqh-rpc
mvn install -DskipTests
```

首次构建会下载 Maven 和 Protobuf 依赖；看到 `BUILD SUCCESS` 表示
协议、核心、普通示例和 Spring Starter 模块均已编译并安装到本地仓库。

### 3. 无注册中心快速验证

这是最短的可运行路径，不需要 Nacos、Etcd 或 Python。

在终端 1 启动 Protobuf 直连提供者：

```bash
mvn -q -f example-provider/pom.xml exec:java \
  -Dexec.mainClass=provider.ProtobufProviderExample
```

启动成功后应看到：

```text
TCP server started on port 8087
```

保持提供者运行，在终端 2 启动 Java 直连消费者：

```bash
mvn -q -f example-consumer/pom.xml exec:java \
  -Dexec.mainClass=consumer.DirectProtobufConsumerExample
```

成功时输出：

```text
Protobuf response: java-client
```

此时已真实完成一次 `Java consumer -> TCP -> Java provider` 调用，
包含协议编解码、Protobuf Envelope、`requestId` 关联和响应解析。
使用 `Ctrl+C` 停止提供者。

可通过 JVM 参数修改直连地址：

```bash
# 提供者修改端口
mvn -q -f example-provider/pom.xml exec:java \
  -Dexec.mainClass=provider.ProtobufProviderExample -Drpc.port=9090

# 消费者修改地址
mvn -q -f example-consumer/pom.xml exec:java \
  -Dexec.mainClass=consumer.DirectProtobufConsumerExample \
  -Drpc.host=127.0.0.1 -Drpc.port=9090
```

### 4. Python 跨语言调用

保持上一节的 `provider.ProtobufProviderExample` 运行，然后在新终端执行：

```bash
cd example-python-consumer
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m grpc_tools.protoc \
  -I ../zqh-rpc-protocol/src/main/proto \
  --python_out=generated \
  ../zqh-rpc-protocol/src/main/proto/wheel_rpc.proto

python -m grpc_tools.protoc \
  -I ../example-common/src/main/proto \
  --python_out=generated \
  ../example-common/src/main/proto/user_service.proto

python consumer.py
```

Windows 需将虚拟环境激活命令替换为 `.venv\Scripts\activate`。
如果所在网络无法访问 PyPI，可在 `pip install` 命令后增加可用的镜像源。

调用成功时输出：

```text
Protobuf response: python-client
```

Python 客户端不使用 Java 反射；它通过生成的 Protobuf 类构造请求，
并按照相同的 16 字节对齐协议头和 Protobuf Envelope 与 Java 服务端通信。

### 5. 启用注册中心的完整示例

该模式用于验证服务注册发现、能力元数据过滤、负载均衡、
Java 链路连接握手和容错链路。

#### 5.1 启动 Nacos

示例配置默认使用 Nacos。以下命令仅用于本地开发，未开启认证：

```bash
docker run -d --name wheel-rpc-nacos \
  -p 8848:8848 -p 9848:9848 \
  -e MODE=standalone \
  -e NACOS_AUTH_ENABLE=false \
  -e NACOS_AUTH_TOKEN=d2hlZWwtcnBjLWxvY2FsLWRldmVsb3BtZW50LXRva2VuLTIwMjY= \
  -e NACOS_AUTH_IDENTITY_KEY=wheel-rpc \
  -e NACOS_AUTH_IDENTITY_VALUE=wheel-rpc-local \
  nacos/nacos-server:v2.5.1
```

使用以下命令查看日志，等待出现 `Nacos started successfully`：

```bash
docker logs -f wheel-rpc-nacos
```

项目使用 Nacos 2.x 的 `8848` HTTP 端口和 `9848` gRPC 端口。
命令中的 Token 和 Identity 只是满足 Nacos 容器启动校验的本地测试值，
不得用于生产环境。
Apple Silicon 环境如果默认镜像无法启动，可按 Nacos 官方说明使用
`v2.5.1-slim` 镜像。更多容器参数参见
[Nacos Docker 官方文档](https://nacos.io/en/docs/latest/quickstart/quick-start-docker/)。

#### 5.2 启动提供者和消费者

终端 1：

```bash
mvn -q -f example-provider/pom.xml exec:java \
  -Dexec.mainClass=provider.ProviderExample
```

终端 2，运行 Java 动态代理消费者：

```bash
mvn -q -f example-consumer/pom.xml exec:java \
  -Dexec.mainClass=consumer.ConsumerExample
```

成功时输出 `zqh`。

终端 2 也可运行通过注册中心发现服务的 Protobuf Java 消费者：

```bash
mvn -q -f example-consumer/pom.xml exec:java \
  -Dexec.mainClass=consumer.ProtobufConsumerExample
```

成功时输出 `Protobuf response: zqh-protobuf`。

#### 5.3 改用 Etcd

如果需要验证 Etcd 实现，可以启动单节点容器：

```bash
docker volume create wheel-rpc-etcd-data
docker run -d --name wheel-rpc-etcd \
  -p 2379:2379 -p 2380:2380 \
  -v wheel-rpc-etcd-data:/etcd-data \
  gcr.io/etcd-development/etcd:v3.5.24 \
  /usr/local/bin/etcd \
  --name wheel-rpc-etcd \
  --data-dir /etcd-data \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://0.0.0.0:2379 \
  --listen-peer-urls http://0.0.0.0:2380 \
  --initial-advertise-peer-urls http://0.0.0.0:2380 \
  --initial-cluster wheel-rpc-etcd=http://0.0.0.0:2380 \
  --initial-cluster-state new
```

将下列两个文件中的注册中心配置同时改为 Etcd：

- `example-provider/src/main/resources/application.properties`
- `example-consumer/src/main/resources/application.properties`

```properties
rpc.registryConfig.registry=etcd
rpc.registryConfig.address=http://localhost:2379
```

### 6. Spring Boot 示例

确保 Nacos 已启动，并且已执行根目录的 `mvn install -DskipTests`。
分别在两个终端启动 Spring Boot 提供者和消费者：

```bash
# 终端 1
mvn -f example-springboot-provider/pom.xml spring-boot:run

# 终端 2
mvn -f example-springboot-consumer/pom.xml spring-boot:run
```

提供者使用 `@RpcService` 暴露服务，消费者使用 `@RpcReference` 注入动态代理，
应用通过 `@EnableRpc` 启用 RPC 能力。消费者启动后会自动调用一次服务，
它的控制台应输出 `yupi`。

### 7. 停止与清理

对运行中的 Java 提供者按 `Ctrl+C`，将触发四阶段优雅下线。
如果需要删除本地示例容器，执行：

```bash
docker rm -f wheel-rpc-nacos wheel-rpc-etcd
```

### 8. 常见问题

- **`Connection refused`**：确认提供者已启动，并检查消费者使用的
  Host 和 Port 是否一致。
- **Nacos 一直重连**：等待 Nacos 日志出现启动成功信息，并确认
  `8848` 和 `9848` 两个端口均已映射。
- **`SpiLoader ... 不存在 key`**：回到项目根目录先执行
  `mvn install -DskipTests`，再启动单个示例模块。
- **Python 找不到 `generated` 中的模块**：确认已在
  `example-python-consumer` 目录执行两条 `grpc_tools.protoc` 命令。
- **`Address already in use`**：停止占用 `8087` 的进程，或按第 3 节的示例
  同时修改提供者和消费者端口。

## 配置说明

Wheel-RPC 从 `application.properties` 中读取 `rpc` 前缀配置。以 Nacos 为例：

```properties
rpc.name=wheel-rpc
rpc.version=2.0
rpc.serverHost=127.0.0.1
rpc.serverPort=8087

rpc.serializer=kryo
rpc.supportedSerializers=kryo,json,jdk,hessian
rpc.supportedProtocolVersions=1
rpc.negotiationTimeoutMillis=3000
rpc.requestTimeoutMillis=5000

rpc.loadBalancer=roundRobin
rpc.retryStrategy=no
rpc.tolerantStrategy=failFast

rpc.registryConfig.registry=nacos
rpc.registryConfig.address=localhost:8848
rpc.registryConfig.timeout=10000

rpc.clientRateLimitEnabled=true
rpc.clientRateLimitCapacity=1000
rpc.clientRateLimitTokensPerSecond=1000
rpc.serverRateLimitEnabled=true
rpc.serverRateLimitCapacity=1000
rpc.serverRateLimitTokensPerSecond=1000

rpc.circuitBreakerEnabled=true
rpc.circuitBreakerWindowSize=20
rpc.circuitBreakerMinimumCalls=10
rpc.circuitBreakerFailureRateThreshold=50
rpc.circuitBreakerSlowCallDurationThresholdMillis=2000
rpc.circuitBreakerSlowCallRateThreshold=50
rpc.circuitBreakerOpenDurationMillis=10000
rpc.circuitBreakerHalfOpenPermittedCalls=1

rpc.ioBackpressureEnabled=true
rpc.clientWriteQueueHighWaterMarkBytes=1048576
rpc.serverWriteQueueHighWaterMarkBytes=1048576

rpc.gracefulShutdownEnabled=true
rpc.gracefulShutdownQuietPeriodMillis=3000
rpc.gracefulShutdownDrainTimeoutMillis=15000
rpc.gracefulShutdownResourceTimeoutMillis=5000
```

### 核心配置项

| 配置项 | 默认值 | 说明 |
|---|---:|---|
| `rpc.serverPort` | `8080` | TCP 服务端口 |
| `rpc.serializer` | `jdk` | Java 链路消费端首选序列化器 |
| `rpc.supportedSerializers` | `jdk,json,kryo,hessian` | Java 链路本节点支持的编码集合 |
| `rpc.supportedProtocolVersions` | `1` | 参与能力协商与校验的线协议版本（当前仅支持 `1`） |
| `rpc.negotiationTimeoutMillis` | `3000` | Java 链路连接能力协商超时 |
| `rpc.requestTimeoutMillis` | `5000` | RPC 请求超时 |
| `rpc.loadBalancer` | `roundRobin` | `roundRobin` / `random` / `consistentHash` / `leastActive` |
| `rpc.retryStrategy` | `no` | `no` / `fixedInterval`；仅幂等方法可重试 |
| `rpc.circuitBreakerFailureRateThreshold` | `50` | 触发实例熔断的失败率百分比 `(0, 100]` |
| `rpc.circuitBreakerSlowCallDurationThresholdMillis` | `2000` | 慢调用判定阈值（ms），`0` 表示关闭慢调用比例熔断 |
| `rpc.circuitBreakerSlowCallRateThreshold` | `50` | 触发实例熔断的慢调用比例百分比 `(0, 100]` |
| `rpc.serverWorkerThreads` | `0` | 服务端业务线程池大小；`0` 表示 EventLoop 直跑，`> 0` 启用有界工作线程池隔离 |
| `rpc.serverWorkerQueueCapacity` | `1024` | 服务端业务线程池等待队列容量（`serverWorkerThreads > 0` 时生效） |
| `rpc.clientWriteQueueHighWaterMarkBytes` | `1048576` | 客户端写队列高水位 |
| `rpc.serverWriteQueueHighWaterMarkBytes` | `1048576` | 服务端写队列高水位 |
| `rpc.gracefulShutdownQuietPeriodMillis` | `3000` | 摘流后等待消费者缓存收敛的时间 |
| `rpc.gracefulShutdownDrainTimeoutMillis` | `15000` | 等待在途请求完成的上限 |
| `rpc.gracefulShutdownResourceTimeoutMillis` | `5000` | 关闭 TCP 资源和 EventLoop 的上限 |

## 协议设计

### 公共消息头

所有消息共用 16 字节定长对齐协议头（协议版本号固定为 `1`，不兼容旧版 17 字节协议），所有多字节整数均使用网络字节序（大端）。

| 偏移 | 字段 | 长度 | 说明 |
|---|---|---:|---|
| `0` | `magic` | 1 B | 协议魔数 |
| `1` | `version \| type` | 1 B | 高 4 bit 为线协议版本（固定 `1`），低 4 bit 为消息类型（请求、响应、心跳、协商等） |
| `2` | `serializer/codec` | 1 B | 序列化器（JDK/JSON/Kryo/Hessian 或 Protobuf Payload Codec） |
| `3` | `status` | 1 B | 处理结果 |
| `4..7` | `bodyLength` | 4 B | 消息体长度（4 字节自然对齐） |
| `8..15` | `requestId` | 8 B | 并发请求关联标识（8 字节自然对齐） |

默认单消息体上限为 8 MiB。收包阶段（`TcpBufferHandlerWrapper`）在读完 16 字节消息头后、缓冲消息体之前，即按顺序校验：

1. `magic` 魔数（固定 `0x1`）；
2. `version` 是否在当前合法版本集合内（仅支持 `1`）；
3. `type` 与 `status` 是否为已定义枚举值；
4. `serializer/codec` 合法性及 Protobuf 编码仅允许用于 `REQUEST`/`RESPONSE` 的约束；
5. 收发端点角色方向（`SERVER` 仅收 `REQUEST`/`NEGOTIATE`/`HEART_BEAT`；`CLIENT` 仅收非 Protobuf 的 `RESPONSE`/`NEGOTIATE_ACK`/`HEART_BEAT`；`PROTOBUF_CLIENT` 仅收 Protobuf `RESPONSE`）；
6. `bodyLength` 范围（`0..8 MiB`）。

解码器（`ProtocolMessageDecoder`）拆分为 `decodeHeader` 与 `decodeBody` 两阶段：服务端排空期回复 `SERVER_DRAINING`、连接能力不匹配回复 `BAD_REQUEST` 以及客户端收到未命中 `pendingRequests` 的孤儿响应时，均仅解析 16 字节消息头并跳过消息体拷贝与反序列化。

### Java 链路连接能力协商

在统一 16 字节线协议（`version = 1`）下，Java 动态代理链路（`serializer = 0..3`，注册能力标识 `wheel-rpc-java`）支持连接级能力协商。提供者将支持的协议版本和序列化器写入注册中心元数据，消费者先在负载均衡前求交集，再于 TCP 连接建立后执行固定二进制握手：

```text
NEGOTIATE
  versionCount(1) + versions(N)
  + serializerCount(1) + serializers(N)

NEGOTIATE_ACK
  accepted(1) + version(1) + serializer(1)
  + messageLength(2) + UTF-8 message
```

注册中心元数据用于预筛选，连接握手用于防止元数据过期，每条请求的消息头再次校验协商结果。无共同能力、握手被拒绝或超时时，消费者会剔除当前实例并从剩余候选集合中重新选址。

没有能力元数据的旧实例会进入兼容路径，便于滚动升级。

### Protobuf 跨语言链路（`wheel-rpc-protobuf`）

跨语言链路复用同一套 16 字节对齐线协议头，固定使用：

```text
version = 1
codec = 4 (protobuf-binary)
wireProtocol = wheel-rpc-protobuf (注册中心能力标识)
schema = protobuf
schemaVersion = 1
```

线协议不再单独分配版本号 `2`，编解码器与服务端统一通过消息头中的 `serializer/codec = 4` 识别 Protobuf Envelope 帧。请求体为 `RpcRequestEnvelope`：

```text
service + method + request_type + payload + attachments + schema_version
```

`payload` 是具体业务请求的 Protobuf Binary，而不是 `.proto` 文件。服务端通过 `service/method` 在 `ProtobufServiceRegistry` 中定位 parser 和 handler，返回稳定状态码与 Protobuf 响应负载。

当前跨语言链路固定使用 Protobuf Binary 和 Schema Version 1，因此不执行序列化方式握手；消费者会在负载均衡前根据注册中心能力元数据（`wheel-rpc-protobuf/protobuf/protobuf-binary`）过滤不兼容实例，并对每帧的 `version = 1`、`codec = 4`、`schemaVersion = 1` 与响应消息类型进行校验。

IDL 位于：

- `zqh-rpc-protocol/src/main/proto/wheel_rpc.proto`
- `example-common/src/main/proto/user_service.proto`

## 超时、限流、熔断与背压

### 哈希时间轮

Java 动态代理请求、连接能力握手和 Protobuf 跨语言请求共用时间轮模型管理超时。默认时间轮包含
512 个槽，每 50 ms 推进一次；跨越多圈的超时任务使用 `remainingRounds` 记录。

超时时通过 `remove(requestId, future)` 条件删除请求，只有删除成功的任务才能将
Future 完成为 `TimeoutException`，避免响应和超时同时发生时的竞态。

### 责任链

消费端默认顺序：

```text
Logging -> Client RateLimit -> Deadline -> Compatibility Filter
        -> LoadBalancer/Reselect -> CircuitBreaker -> Idempotent Retry -> TCP
```

提供端默认顺序：

```text
Logging -> Deadline -> Server RateLimit -> Service Invocation -> Error Mapping
```

限流、背压、协商失败、服务端 draining 和线程中断不计入熔断失败率与慢调用比例，
也不会在同一实例原地重试。当窗口内失败率或慢调用比例任一达到阈值时即触发实例熔断，
半开探测期同样按双阈值决定恢复或重新熔断。只有显式标记 `@RpcIdempotent` 的 Java 方法才可以进入重试链。

### Netty 写队列水位

Wheel-RPC 通过 Vert.x `setWriteQueueMaxSize(high)` 配置 Netty 写队列。低水位为高水位的一半：

- 客户端在创建 Future 和超时任务前检查高水位，过载时立即失败或重新选址。
- 服务端写队列达到高水位时暂停当前连接的入站读取，收到 drain 事件后恢复。

## 四阶段优雅下线

1. **摘流**：停止配置监听与续期资格，同步从注册中心注销本进程发布的实例。
2. **冷静期**：继续处理请求，等待注册中心通知和消费者本地缓存收敛。
3. **排空**：停止执行新业务请求，等待在途请求完成且响应写出。旧长连接上的
   新请求会收到 `SERVER_DRAINING`，消费者会选择其他实例。
4. **关闭资源**：关闭监听端口、复用连接、EventLoop、心跳、Watcher 和注册中心客户端。

排空超时或中间阶段出现异常时，第四阶段仍会尝试执行。普通 Java 进程使用 JVM
Shutdown Hook，Spring 容器通过 `DisposableBean` 进入同一关闭流程。

应用也可以主动触发：

```java
ProviderShutdownManager.getInstance().shutdown();
```

## SPI 扩展

内置扩展放在 `META-INF/system/`，业务自定义扩展放在 `META-INF/custom/`。
配置文件格式为：

```properties
extensionName=fully.qualified.ImplementationClass
```

例如自定义序列化器：

```properties
customJson=com.example.rpc.CustomJsonSerializer
```

实现类需要实现对应接口。`SpiLoader` 会合并双目录配置，并通过 `computeIfAbsent` 进行原子单例缓存。

## 测试与压测

编译并安装根 Maven Reactor 中的全部模块：

```bash
mvn install -DskipTests
```

运行不依赖外部注册中心的默认测试：

```bash
mvn test
```

`RegistryTest` 默认跳过。启动 Etcd 后可显式运行该集成测试：

```bash
mvn -pl zqh-rpc-core -Dtest=RegistryTest \
  -Drpc.registry.it=true test
```

注册中心集成测试包含一个 60 秒心跳观察用例，运行时间会长于默认测试。

单机回环压测入口为：

```text
zqh-rpc-core/src/test/java/server/tcp/RpcPerformanceBenchmark.java
```

该类不以 `Test` 结尾，不会被常规 Surefire 任务自动执行，可通过 IDE 或 `mvn` 显式运行其 `main` 方法复现。

## 当前能力边界

- 线协议已重构为 16 字节对齐格式且当前仅支持版本号 `1`，不再兼容旧版 17 字节协议。
- 已实现的 Java 链路序列化器为 JDK、Jackson、Kryo 和 Hessian，当前没有 Gson 实现。
- 已实现的外部注册中心为 Etcd 和 Nacos，当前没有 Redis 注册中心实现。
- Protobuf 跨语言链路当前固定使用 Protobuf Binary（`codec = 4`）和 Schema Version 1，还没有多 Schema 版本并行的线上实现。
- 当前过滤器链没有内置灰度路由、认证和服务端幂等缓存过滤器。
- 已有压测为单 JVM 本机回环测试，不能直接代表跨机网络、容器或云环境性能。

## 项目结构

```text
.
├── docs
├── zqh-rpc-core
├── zqh-rpc-protocol
├── zqh-rpc-spring-starter
├── zqh-rpc-easy
├── example-common
├── example-provider
├── example-consumer
├── example-python-consumer
├── example-springboot-provider
└── example-springboot-consumer
```

## 参与贡献

欢迎通过 Issue 提交问题、协议兼容性建议和可复现性能报告。提交代码前请确保：

1. 修改与当前 16 字节对齐线协议（版本 `1`）及 Protobuf Envelope 保持兼容，或在文档中明确说明破坏性变更。
2. 为超时、连接关闭、重试或资源释放等并发逻辑补充测试。
3. 不将未经复现的性能数据作为项目结论。
