package protocol.protobuf;

import model.ServiceMetaInfo;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Protobuf 跨语言调用模式的能力声明与元数据工具。
 */
public final class ProtobufProtocolSupport {

    public static final String WIRE_PROTOCOL_JAVA = "wheel-rpc-java";
    public static final String WIRE_PROTOCOL_PROTOBUF = "wheel-rpc-protobuf";
    public static final String SCHEMA_JAVA = "java";
    public static final String SCHEMA_PROTOBUF = "protobuf";
    public static final String SCHEMA_VERSION_1 = "1";
    public static final String CODEC_PROTOBUF_BINARY = "protobuf-binary";
    public static final byte CODEC_PROTOBUF_BINARY_ID = 4;

    private ProtobufProtocolSupport() {
    }

    public static void applyJavaProviderCapabilities(ServiceMetaInfo metaInfo,
                                                     List<String> serializers) {
        add(metaInfo.getSupportedWireProtocols(), WIRE_PROTOCOL_JAVA);
        add(metaInfo.getSupportedSchemas(), SCHEMA_JAVA);
        if (serializers != null) {
            for (String serializer : serializers) {
                add(metaInfo.getSupportedPayloadCodecs(), serializer);
            }
        }
    }

    public static void applyProviderCapabilities(ServiceMetaInfo metaInfo) {
        add(metaInfo.getSupportedWireProtocols(), WIRE_PROTOCOL_PROTOBUF);
        add(metaInfo.getSupportedSchemas(), SCHEMA_PROTOBUF);
        add(metaInfo.getSupportedSchemaVersions(), SCHEMA_VERSION_1);
        add(metaInfo.getSupportedPayloadCodecs(), CODEC_PROTOBUF_BINARY);
    }

    /**
     * 用于注册中心路由前筛选。未声明 Protobuf 能力元数据的实例不会被误选。
     */
    public static boolean isCompatible(ServiceMetaInfo metaInfo) {
        return contains(metaInfo.getSupportedWireProtocols(), WIRE_PROTOCOL_PROTOBUF)
                && contains(metaInfo.getSupportedSchemas(), SCHEMA_PROTOBUF)
                && contains(metaInfo.getSupportedSchemaVersions(), SCHEMA_VERSION_1)
                && contains(metaInfo.getSupportedPayloadCodecs(), CODEC_PROTOBUF_BINARY);
    }

    public static String join(List<String> values) {
        if (values == null || values.isEmpty()) {
            return "";
        }
        Set<String> normalized = new LinkedHashSet<>();
        for (String value : values) {
            String item = normalize(value);
            if (item != null) {
                normalized.add(item);
            }
        }
        return String.join(",", normalized);
    }

    public static List<String> parse(String value) {
        if (value == null || value.trim().isEmpty()) {
            return new ArrayList<>();
        }
        Set<String> result = new LinkedHashSet<>();
        Collections.addAll(result, value.toLowerCase(Locale.ROOT).split(","));
        List<String> normalized = new ArrayList<>();
        for (String item : result) {
            String valueItem = normalize(item);
            if (valueItem != null) {
                normalized.add(valueItem);
            }
        }
        return normalized;
    }

    private static boolean contains(List<String> values, String expected) {
        if (values == null) {
            return false;
        }
        for (String value : values) {
            if (expected.equals(normalize(value))) {
                return true;
            }
        }
        return false;
    }

    private static void add(List<String> values, String value) {
        if (values != null && !values.contains(value)) {
            values.add(value);
        }
    }

    private static String normalize(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return value.trim().toLowerCase(Locale.ROOT);
    }
}
