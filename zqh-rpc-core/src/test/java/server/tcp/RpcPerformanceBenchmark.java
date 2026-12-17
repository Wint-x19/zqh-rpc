package server.tcp;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.google.protobuf.StringValue;
import config.RpcApplication;
import config.RpcConfig;
import filter.consumer.ConsumerFilterContext;
import filter.consumer.ConsumerFilterPipeline;
import loadbalance.LoadBalancer;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import org.slf4j.LoggerFactory;
import protocol.ProtocolConstant;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageSerializerEnum;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiator;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.ProtobufServiceRegistry;
import protocol.protobuf.generated.RpcRequestEnvelope;
import retry.NoRetryStrategy;
import server.VertxTcpServer;
import timer.HashedWheelTimer;

import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 可复现的单机回环 RPC 基准。它不会被 Surefire 默认执行，需要通过 main 显式启动。
 *
 * <p>压测同时运行客户端和服务端，结果只能与文件中记录的机器、JDK、
 * 并发度、负载大小和版本一起引用。</p>
 */
public final class RpcPerformanceBenchmark {

    private static final String SERVICE = BenchmarkEchoService.class.getName();
    private static final String V1_METHOD = "echo";
    private static final String V2_METHOD = "Echo";
    private static final int MAX_TOTAL_LATENCY_SAMPLES = 500_000;

    private final int warmupSeconds = integerProperty("benchmark.warmupSeconds", 2);
    private final int measureSeconds = integerProperty("benchmark.measureSeconds", 5);
    private final int trials = integerProperty("benchmark.trials", 3);
    private final int payloadBytes = integerProperty("benchmark.payloadBytes", 128);
    private final int failoverRequests = integerProperty("benchmark.failoverRequests", 10_000);
    private final int wheelTasks = integerProperty("benchmark.wheelTasks", 200_000);
    private final String payload = repeatAscii('x', payloadBytes);

    private RpcConfig config;
    private VertxTcpServer primary;
    private VertxTcpServer secondary;
    private ServiceMetaInfo primaryV1;
    private ServiceMetaInfo primaryV2;

    public static void main(String[] args) throws Exception {
        disableApplicationLogs();
        RpcPerformanceBenchmark benchmark = new RpcPerformanceBenchmark();
        benchmark.execute();
    }

    private void execute() throws Exception {
        validateSettings();
        configureRpc();
        registerServices();
        primary = startServer();
        primaryV1 = v1Meta(primary.getCurrentPort());
        primaryV2 = v2Meta(primary.getCurrentPort());

        System.out.println("# Wheel-RPC reproducible benchmark");
        System.out.println("ENV os=" + System.getProperty("os.name") + " "
                + System.getProperty("os.version") + " arch=" + System.getProperty("os.arch")
                + " java=" + System.getProperty("java.version")
                + " processors=" + Runtime.getRuntime().availableProcessors());
        System.out.println("CONFIG warmupSeconds=" + warmupSeconds
                + " measureSeconds=" + measureSeconds
                + " trials=" + trials
                + " payloadBytes=" + payloadBytes
                + " maxBodyBytes=" + ProtocolConstant.MAX_BODY_LENGTH
                + " maxHeapMiB=" + Runtime.getRuntime().maxMemory() / 1024L / 1024L);

        try {
            printWireSizes();
            List<AggregateResult> results = new ArrayList<>();
            results.add(runNetworkScenario("V2-protobuf-c1", 1, protobufOperation(primaryV2)));
            results.add(runNetworkScenario("V2-protobuf-c16", 16, protobufOperation(primaryV2)));
            results.add(runNetworkScenario("V2-protobuf-c64", 64, protobufOperation(primaryV2)));
            results.add(runV1Scenario("jdk", 32));
            results.add(runV1Scenario("json", 32));
            results.add(runV1Scenario("kryo", 32));
            results.add(runV1Scenario("hessian", 32));
            results.add(runNetworkScenario("V2-protobuf-c32", 32, protobufOperation(primaryV2)));
            printSummary(results);

            WheelResult wheel = runWheelStress();
            System.out.println(String.format(Locale.ROOT,
                    "WHEEL tasks=%d scheduleOpsPerSec=%.0f cancelAndPurgeMs=%.3f residual=%d",
                    wheel.tasks, wheel.scheduleOpsPerSecond,
                    wheel.cancelAndPurgeMillis, wheel.residual));

            FailoverResult failover = runGracefulFailoverExercise();
            System.out.println(String.format(Locale.ROOT,
                    "FAILOVER requests=%d success=%d failures=%d drainRejections=%d "
                            + "throughputOpsPerSec=%.0f p99Ms=%.3f connections=%d",
                    failover.requests, failover.success, failover.failures,
                    failover.drainRejections, failover.throughputOpsPerSecond,
                    nanosToMillis(failover.p99Nanos), failover.connections));
        } finally {
            ProtobufServiceRegistry.clear();
            registry.LocalRegistry.remove(SERVICE);
            VertxTcpClient.shutdown().get(10L, TimeUnit.SECONDS);
            VertxProtobufClient.shutdown().get(10L, TimeUnit.SECONDS);
            if (primary != null) {
                primary.stop(10_000L);
            }
            if (secondary != null) {
                secondary.stop(10_000L);
            }
        }
    }

    private void configureRpc() throws Exception {
        config = new RpcConfig();
        config.setServerHost("127.0.0.1");
        config.setRequestTimeoutMillis(10_000L);
        config.setNegotiationTimeoutMillis(3_000L);
        config.setSupportedProtocolVersions(
                Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));
        config.setSupportedSerializers(
                Arrays.asList("jdk", "json", "kryo", "hessian"));
        config.setClientRateLimitEnabled(false);
        config.setServerRateLimitEnabled(false);
        config.setCircuitBreakerEnabled(false);
        config.setIoBackpressureEnabled(true);
        config.setClientWriteQueueHighWaterMarkBytes(1024 * 1024);
        config.setServerWriteQueueHighWaterMarkBytes(1024 * 1024);

        Field field = RpcApplication.class.getDeclaredField("rpcConfig");
        field.setAccessible(true);
        field.set(null, config);
    }

    private void registerServices() {
        registry.LocalRegistry.register(SERVICE, BenchmarkEchoServiceImpl.class);
        ProtobufServiceRegistry.register(
                SERVICE,
                V2_METHOD,
                StringValue.getDefaultInstance(),
                StringValue.getDefaultInstance(),
                request -> StringValue.of(request.getValue()));
    }

    private VertxTcpServer startServer() throws Exception {
        int port = findFreePort();
        VertxTcpServer server = new VertxTcpServer();
        server.doStart(port);
        awaitListening(port);
        return server;
    }

    private AggregateResult runV1Scenario(String serializer, int concurrency) throws Exception {
        config.setSerializer(serializer);
        VertxTcpClient.clearConnections();
        Thread.sleep(50L);
        return runNetworkScenario(
                "V1-" + serializer + "-c" + concurrency,
                concurrency,
                v1Operation(primaryV1));
    }

    private AggregateResult runNetworkScenario(
            String name,
            int concurrency,
            Callable<Void> operation) throws Exception {
        List<PhaseResult> measurements = new ArrayList<>();
        for (int trial = 1; trial <= trials; trial++) {
            runPhase(concurrency, warmupSeconds, operation, false);
            PhaseResult measured = runPhase(concurrency, measureSeconds, operation, true);
            if (measured.failures > 0L) {
                throw new IllegalStateException(name + " 压测失败: failures="
                        + measured.failures + ", firstError=" + measured.firstError);
            }
            measurements.add(measured);
            System.out.println(String.format(Locale.ROOT,
                    "TRIAL name=%s trial=%d success=%d failures=%d opsPerSec=%.0f "
                            + "p50Ms=%.3f p95Ms=%.3f p99Ms=%.3f",
                    name, trial, measured.success, measured.failures,
                    measured.opsPerSecond(), nanosToMillis(measured.percentile(0.50D)),
                    nanosToMillis(measured.percentile(0.95D)),
                    nanosToMillis(measured.percentile(0.99D))));
        }
        int connections = name.startsWith("V2-")
                ? VertxProtobufClient.getConnectionCount()
                : VertxTcpClient.getConnectionCount();
        return AggregateResult.median(name, concurrency, connections, measurements);
    }

    private PhaseResult runPhase(
            int concurrency,
            int seconds,
            Callable<Void> operation,
            boolean sampleLatency) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        AtomicLong deadlineNanos = new AtomicLong();
        AtomicReference<Throwable> firstError = new AtomicReference<>();
        List<Future<WorkerResult>> futures = new ArrayList<>();
        int sampleLimit = Math.max(1_000, MAX_TOTAL_LATENCY_SAMPLES / concurrency);

        for (int i = 0; i < concurrency; i++) {
            futures.add(executor.submit(() -> {
                ready.countDown();
                start.await();
                WorkerResult worker = new WorkerResult(sampleLatency ? sampleLimit : 0);
                while (System.nanoTime() < deadlineNanos.get()) {
                    long began = sampleLatency ? System.nanoTime() : 0L;
                    try {
                        operation.call();
                        worker.success++;
                        if (sampleLatency) {
                            worker.samples.add(System.nanoTime() - began);
                        }
                    } catch (Throwable throwable) {
                        worker.failures++;
                        firstError.compareAndSet(null, throwable);
                    }
                }
                return worker;
            }));
        }

        ready.await();
        long began = System.nanoTime();
        deadlineNanos.set(began + TimeUnit.SECONDS.toNanos(seconds));
        start.countDown();

        long success = 0L;
        long failures = 0L;
        List<Long> latencies = sampleLatency ? new ArrayList<>() : Collections.emptyList();
        for (Future<WorkerResult> future : futures) {
            WorkerResult worker = future.get();
            success += worker.success;
            failures += worker.failures;
            if (sampleLatency) {
                worker.samples.appendTo(latencies);
            }
        }
        long elapsed = System.nanoTime() - began;
        executor.shutdown();
        executor.awaitTermination(10L, TimeUnit.SECONDS);
        return new PhaseResult(success, failures, elapsed, latencies, firstError.get());
    }

    private Callable<Void> v1Operation(ServiceMetaInfo provider) {
        return () -> {
            RpcResponse response = VertxTcpClient.doRequest(v1Request(), provider);
            if (!payload.equals(response.getData())) {
                throw new IllegalStateException("V1 响应校验失败");
            }
            return null;
        };
    }

    private Callable<Void> protobufOperation(ServiceMetaInfo provider) {
        StringValue request = StringValue.of(payload);
        return () -> {
            StringValue response = VertxProtobufClient.doRequest(
                    provider, SERVICE, V2_METHOD, request,
                    StringValue.getDefaultInstance());
            if (!payload.equals(response.getValue())) {
                throw new IllegalStateException("V2 响应校验失败");
            }
            return null;
        };
    }

    private RpcRequest v1Request() {
        return RpcRequest.builder()
                .serviceName(SERVICE)
                .methodName(V1_METHOD)
                .parameterTypes(new Class<?>[]{String.class})
                .args(new Object[]{payload})
                .deadlineEpochMillis(0L)
                .idempotent(false)
                .build();
    }

    private WheelResult runWheelStress() throws Exception {
        HashedWheelTimer timer = new HashedWheelTimer(
                10L, TimeUnit.MILLISECONDS, 512, "rpc-benchmark-wheel");
        List<HashedWheelTimer.Timeout> timeouts = new ArrayList<>(wheelTasks);
        try {
            long scheduleBegan = System.nanoTime();
            for (int i = 0; i < wheelTasks; i++) {
                timeouts.add(timer.schedule(() -> {
                }, 1L, TimeUnit.HOURS));
            }
            long scheduleElapsed = System.nanoTime() - scheduleBegan;
            long purgeBegan = System.nanoTime();
            for (HashedWheelTimer.Timeout timeout : timeouts) {
                timeout.cancel();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
            while (timer.pendingTimeouts() != 0L && System.nanoTime() < deadline) {
                Thread.sleep(1L);
            }
            long purgeElapsed = System.nanoTime() - purgeBegan;
            return new WheelResult(
                    wheelTasks,
                    wheelTasks * 1_000_000_000D / scheduleElapsed,
                    purgeElapsed / 1_000_000D,
                    timer.pendingTimeouts());
        } finally {
            timer.close();
        }
    }

    private FailoverResult runGracefulFailoverExercise() throws Exception {
        config.setSerializer("jdk");
        VertxTcpClient.clearConnections();
        Thread.sleep(50L);
        secondary = startServer();
        ServiceMetaInfo secondaryMeta = v1Meta(secondary.getCurrentPort());

        // 先建立到旧实例的复用连接，模拟消费者缓存还没有收敛。
        v1Operation(primaryV1).call();
        primary.beginDraining();
        long rejectedBefore = primary.getRejectedDuringDrainCount();

        LoadBalancer alwaysFirst = (params, candidates) -> candidates.get(0);
        Callable<Void> operation = () -> {
            RpcRequest request = v1Request();
            ConsumerFilterContext context = new ConsumerFilterContext(
                    request,
                    config,
                    Arrays.asList(primaryV1, secondaryMeta),
                    alwaysFirst,
                    new NoRetryStrategy());
            RpcResponse response = ConsumerFilterPipeline.invoke(
                    context,
                    invocation -> VertxTcpClient.doRequest(
                            invocation.getRequest(), invocation.getSelectedInstance()));
            if (!payload.equals(response.getData())) {
                throw new IllegalStateException("优雅下线换址后响应校验失败");
            }
            return null;
        };

        CountResult result = runCounted(16, failoverRequests, operation);
        return new FailoverResult(
                failoverRequests,
                result.success,
                result.failures,
                primary.getRejectedDuringDrainCount() - rejectedBefore,
                result.success * 1_000_000_000D / result.elapsedNanos,
                result.percentile(0.99D),
                VertxTcpClient.getConnectionCount());
    }

    private CountResult runCounted(
            int concurrency,
            int operationCount,
            Callable<Void> operation) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<WorkerResult>> futures = new ArrayList<>();
        int sampleLimit = Math.max(1_000, MAX_TOTAL_LATENCY_SAMPLES / concurrency);

        for (int workerIndex = 0; workerIndex < concurrency; workerIndex++) {
            final int index = workerIndex;
            futures.add(executor.submit(() -> {
                ready.countDown();
                start.await();
                WorkerResult worker = new WorkerResult(sampleLimit);
                for (int operationIndex = index;
                     operationIndex < operationCount;
                     operationIndex += concurrency) {
                    long began = System.nanoTime();
                    try {
                        operation.call();
                        worker.success++;
                        worker.samples.add(System.nanoTime() - began);
                    } catch (Throwable throwable) {
                        worker.failures++;
                    }
                }
                return worker;
            }));
        }

        ready.await();
        long began = System.nanoTime();
        start.countDown();
        long success = 0L;
        long failures = 0L;
        List<Long> samples = new ArrayList<>();
        for (Future<WorkerResult> future : futures) {
            WorkerResult worker = future.get();
            success += worker.success;
            failures += worker.failures;
            worker.samples.appendTo(samples);
        }
        long elapsed = System.nanoTime() - began;
        executor.shutdown();
        executor.awaitTermination(10L, TimeUnit.SECONDS);
        return new CountResult(success, failures, elapsed, samples);
    }

    private void printWireSizes() throws Exception {
        List<String> serializers = Arrays.asList("jdk", "json", "kryo", "hessian");
        for (String serializer : serializers) {
            ProtocolMessageSerializerEnum type =
                    ProtocolMessageSerializerEnum.getEnumByValue(serializer);
            ProtocolMessage<RpcRequest> message = new ProtocolMessage<>();
            message.setHeader(header(
                    ProtocolConstant.PROTOCOL_VERSION,
                    (byte) type.getKey(),
                    ProtocolMessageTypeEnum.REQUEST));
            message.setBody(v1Request());
            int bytes = ProtocolMessageEncoder.encode(message).length();
            System.out.println("WIRE codec=" + serializer + " requestFrameBytes=" + bytes);
        }

        RpcRequestEnvelope request = RpcRequestEnvelope.newBuilder()
                .setService(SERVICE)
                .setMethod(V2_METHOD)
                .setRequestType(StringValue.getDescriptor().getFullName())
                .setPayload(StringValue.of(payload).toByteString())
                .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                .putAttachments("rpc-deadline-epoch-ms", "1700000000000")
                .build();
        ProtocolMessage<RpcRequestEnvelope> message = new ProtocolMessage<>();
        message.setHeader(header(
                ProtocolConstant.PROTOCOL_VERSION,
                ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                ProtocolMessageTypeEnum.REQUEST));
        message.setBody(request);
        System.out.println("WIRE codec=protobuf requestFrameBytes="
                + ProtocolMessageEncoder.encode(message).length());
    }

    private ProtocolMessage.Header header(
            byte version,
            byte serializer,
            ProtocolMessageTypeEnum type) {
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(version);
        header.setSerializer(serializer);
        header.setType((byte) type.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(1L);
        return header;
    }

    private ServiceMetaInfo v1Meta(int port) {
        ServiceMetaInfo meta = new ServiceMetaInfo();
        meta.setServiceName(SERVICE);
        meta.setServiceHost("127.0.0.1");
        meta.setServicePort(port);
        ProtocolNegotiator.applyProviderCapabilities(meta, config);
        return meta;
    }

    private ServiceMetaInfo v2Meta(int port) {
        ServiceMetaInfo meta = new ServiceMetaInfo();
        meta.setServiceName(SERVICE);
        meta.setServiceHost("127.0.0.1");
        meta.setServicePort(port);
        ProtobufProtocolSupport.applyProviderCapabilities(meta);
        return meta;
    }

    private void printSummary(List<AggregateResult> results) {
        System.out.println("| scenario | concurrency | connections | median ops/s | p50 ms | p95 ms | p99 ms | failures |");
        System.out.println("|---|---:|---:|---:|---:|---:|---:|---:|");
        for (AggregateResult result : results) {
            System.out.println(String.format(Locale.ROOT,
                    "| %s | %d | %d | %.0f | %.3f | %.3f | %.3f | %d |",
                    result.name, result.concurrency, result.connections, result.opsPerSecond,
                    nanosToMillis(result.p50Nanos), nanosToMillis(result.p95Nanos),
                    nanosToMillis(result.p99Nanos), result.failures));
        }
    }

    private void validateSettings() {
        if (warmupSeconds <= 0 || measureSeconds <= 0 || trials <= 0
                || payloadBytes <= 0 || failoverRequests <= 0 || wheelTasks <= 0) {
            throw new IllegalArgumentException("压测参数必须为正数");
        }
    }

    private static int integerProperty(String name, int defaultValue) {
        return Integer.parseInt(System.getProperty(name, Integer.toString(defaultValue)));
    }

    private static String repeatAscii(char value, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, value);
        return new String(chars);
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    private static void awaitListening(int port) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        Throwable lastFailure = null;
        while (System.nanoTime() < deadline) {
            try (Socket ignored = new Socket("127.0.0.1", port)) {
                return;
            } catch (Throwable throwable) {
                lastFailure = throwable;
                Thread.sleep(20L);
            }
        }
        throw new IllegalStateException("RPC 服务未在限定时间内启动: " + port, lastFailure);
    }

    private static void disableApplicationLogs() {
        org.slf4j.Logger root = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        if (root instanceof Logger) {
            ((Logger) root).setLevel(Level.WARN);
        }
    }

    private static double nanosToMillis(long nanos) {
        return nanos / 1_000_000D;
    }

    public interface BenchmarkEchoService {
        String echo(String value);
    }

    public static final class BenchmarkEchoServiceImpl implements BenchmarkEchoService {
        @Override
        public String echo(String value) {
            return value;
        }
    }

    private static final class LongSamples {
        private final long[] values;
        private long seen;
        private int size;

        private LongSamples(int capacity) {
            this.values = new long[Math.max(0, capacity)];
        }

        private void add(long value) {
            seen++;
            if (values.length == 0) {
                return;
            }
            if (size < values.length) {
                values[size++] = value;
                return;
            }
            long candidate = ThreadLocalRandom.current().nextLong(seen);
            if (candidate < values.length) {
                values[(int) candidate] = value;
            }
        }

        private void appendTo(List<Long> output) {
            for (int i = 0; i < size; i++) {
                output.add(values[i]);
            }
        }
    }

    private static final class WorkerResult {
        private final LongSamples samples;
        private long success;
        private long failures;

        private WorkerResult(int sampleLimit) {
            this.samples = new LongSamples(sampleLimit);
        }
    }

    private static final class PhaseResult {
        private final long success;
        private final long failures;
        private final long elapsedNanos;
        private final long[] sortedLatencies;
        private final Throwable firstError;

        private PhaseResult(long success,
                            long failures,
                            long elapsedNanos,
                            List<Long> latencies,
                            Throwable firstError) {
            this.success = success;
            this.failures = failures;
            this.elapsedNanos = elapsedNanos;
            this.firstError = firstError;
            this.sortedLatencies = toSortedArray(latencies);
        }

        private double opsPerSecond() {
            return success * 1_000_000_000D / elapsedNanos;
        }

        private long percentile(double percentile) {
            return RpcPerformanceBenchmark.percentile(sortedLatencies, percentile);
        }
    }

    private static final class AggregateResult {
        private final String name;
        private final int concurrency;
        private final int connections;
        private final double opsPerSecond;
        private final long p50Nanos;
        private final long p95Nanos;
        private final long p99Nanos;
        private final long failures;

        private AggregateResult(String name,
                                int concurrency,
                                int connections,
                                double opsPerSecond,
                                long p50Nanos,
                                long p95Nanos,
                                long p99Nanos,
                                long failures) {
            this.name = name;
            this.concurrency = concurrency;
            this.connections = connections;
            this.opsPerSecond = opsPerSecond;
            this.p50Nanos = p50Nanos;
            this.p95Nanos = p95Nanos;
            this.p99Nanos = p99Nanos;
            this.failures = failures;
        }

        private static AggregateResult median(
                String name,
                int concurrency,
                int connections,
                List<PhaseResult> trials) {
            List<PhaseResult> sortedByThroughput = new ArrayList<>(trials);
            sortedByThroughput.sort(Comparator.comparingDouble(PhaseResult::opsPerSecond));
            PhaseResult median = sortedByThroughput.get(sortedByThroughput.size() / 2);
            long failures = 0L;
            for (PhaseResult trial : trials) {
                failures += trial.failures;
            }
            return new AggregateResult(
                    name,
                    concurrency,
                    connections,
                    median.opsPerSecond(),
                    median.percentile(0.50D),
                    median.percentile(0.95D),
                    median.percentile(0.99D),
                    failures);
        }
    }

    private static final class WheelResult {
        private final int tasks;
        private final double scheduleOpsPerSecond;
        private final double cancelAndPurgeMillis;
        private final long residual;

        private WheelResult(int tasks,
                            double scheduleOpsPerSecond,
                            double cancelAndPurgeMillis,
                            long residual) {
            this.tasks = tasks;
            this.scheduleOpsPerSecond = scheduleOpsPerSecond;
            this.cancelAndPurgeMillis = cancelAndPurgeMillis;
            this.residual = residual;
        }
    }

    private static final class CountResult {
        private final long success;
        private final long failures;
        private final long elapsedNanos;
        private final long[] sortedLatencies;

        private CountResult(long success,
                            long failures,
                            long elapsedNanos,
                            List<Long> latencies) {
            this.success = success;
            this.failures = failures;
            this.elapsedNanos = elapsedNanos;
            this.sortedLatencies = toSortedArray(latencies);
        }

        private long percentile(double value) {
            return RpcPerformanceBenchmark.percentile(sortedLatencies, value);
        }
    }

    private static final class FailoverResult {
        private final int requests;
        private final long success;
        private final long failures;
        private final long drainRejections;
        private final double throughputOpsPerSecond;
        private final long p99Nanos;
        private final int connections;

        private FailoverResult(int requests,
                               long success,
                               long failures,
                               long drainRejections,
                               double throughputOpsPerSecond,
                               long p99Nanos,
                               int connections) {
            this.requests = requests;
            this.success = success;
            this.failures = failures;
            this.drainRejections = drainRejections;
            this.throughputOpsPerSecond = throughputOpsPerSecond;
            this.p99Nanos = p99Nanos;
            this.connections = connections;
        }
    }

    private static long[] toSortedArray(List<Long> values) {
        long[] result = new long[values.size()];
        for (int i = 0; i < values.size(); i++) {
            result[i] = values.get(i);
        }
        Arrays.sort(result);
        return result;
    }

    private static long percentile(long[] sortedValues, double percentile) {
        if (sortedValues.length == 0) {
            return 0L;
        }
        int index = (int) Math.ceil(percentile * sortedValues.length) - 1;
        return sortedValues[Math.max(0, Math.min(index, sortedValues.length - 1))];
    }
}
