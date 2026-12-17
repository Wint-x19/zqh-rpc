package protocol;

import config.RpcConfig;
import model.ServiceMetaInfo;
import protocol.protobuf.ProtobufProtocolSupport;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 注册中心能力筛选和 TCP 握手共用的协商逻辑。
 */
public final class ProtocolNegotiator {

    private ProtocolNegotiator() {
    }

    public static void applyProviderCapabilities(ServiceMetaInfo metaInfo, RpcConfig config) {
        List<String> serializers = getSupportedSerializers(config);
        metaInfo.setSupportedSerializers(serializers);
        metaInfo.setSupportedProtocolVersions(getSupportedProtocolVersions(config));
        ProtobufProtocolSupport.applyJavaProviderCapabilities(metaInfo, serializers);
    }

    public static List<String> getSupportedSerializers(RpcConfig config) {
        List<String> configured = config == null ? null : config.getSupportedSerializers();
        Set<String> normalized = new LinkedHashSet<>();
        if (configured != null) {
            for (String value : configured) {
                String serializer = normalizeSerializer(value);
                if (serializer != null) {
                    normalized.add(serializer);
                }
            }
        }
        if (normalized.isEmpty()) {
            if (configured != null && !configured.isEmpty()) {
                throw new IllegalArgumentException("配置的序列化方式均不受当前协议支持: " + configured);
            }
            for (ProtocolMessageSerializerEnum value : ProtocolMessageSerializerEnum.values()) {
                normalized.add(value.getValue());
            }
        }
        return new ArrayList<>(normalized);
    }

    public static List<String> getClientPreferredSerializers(RpcConfig config) {
        List<String> supported = getSupportedSerializers(config);
        Set<String> ordered = new LinkedHashSet<>();
        String preferred = normalizeSerializer(config == null ? null : config.getSerializer());
        if (preferred != null && supported.contains(preferred)) {
            ordered.add(preferred);
        }
        ordered.addAll(supported);
        return new ArrayList<>(ordered);
    }

    public static List<Byte> getSupportedProtocolVersions(RpcConfig config) {
        List<Byte> configured = config == null ? null : config.getSupportedProtocolVersions();
        Set<Byte> versions = new LinkedHashSet<>();
        if (configured != null) {
            for (Byte version : configured) {
                // 新协议版本号必须在合法版本集合内，不兼容旧版协议版本。
                if (version != null && ProtocolConstant.isSupportedVersion(version)) {
                    versions.add(version);
                }
            }
        }
        if (versions.isEmpty()) {
            if (configured != null && !configured.isEmpty()) {
                throw new IllegalArgumentException(
                        "仅支持新协议版本 " + ProtocolConstant.PROTOCOL_VERSION + ": " + configured);
            }
            versions.add(ProtocolConstant.PROTOCOL_VERSION);
        }
        return new ArrayList<>(versions);
    }

    public static List<String> getCommonSerializers(List<String> clientPreferences,
                                                     List<String> providerSupported) {
        if (clientPreferences == null || clientPreferences.isEmpty()) {
            return Collections.emptyList();
        }
        Set<String> provider = normalizeSerializers(providerSupported);
        // 旧版节点没有能力元数据，先乐观兼容，由连接握手做最终确认。
        boolean legacyProvider = provider.isEmpty();
        List<String> result = new ArrayList<>();
        for (String value : clientPreferences) {
            String serializer = normalizeSerializer(value);
            if (serializer != null && (legacyProvider || provider.contains(serializer)) && !result.contains(serializer)) {
                result.add(serializer);
            }
        }
        return result;
    }

    public static List<Byte> getCommonProtocolVersions(List<Byte> clientPreferences,
                                                        List<Byte> providerSupported) {
        if (clientPreferences == null || clientPreferences.isEmpty()) {
            return Collections.emptyList();
        }
        Set<Byte> provider = new LinkedHashSet<>();
        if (providerSupported != null) {
            provider.addAll(providerSupported);
            provider.remove(null);
        }
        boolean legacyProvider = provider.isEmpty();
        List<Byte> result = new ArrayList<>();
        for (Byte version : clientPreferences) {
            if (version != null && (legacyProvider || provider.contains(version)) && !result.contains(version)) {
                result.add(version);
            }
        }
        return result;
    }

    public static boolean isCompatible(RpcConfig clientConfig, ServiceMetaInfo provider) {
        return !getCommonSerializers(
                getClientPreferredSerializers(clientConfig), provider.getSupportedSerializers()).isEmpty()
                && !getCommonProtocolVersions(
                getSupportedProtocolVersions(clientConfig), provider.getSupportedProtocolVersions()).isEmpty();
    }

    public static List<Byte> toSerializerIds(List<String> serializerNames) {
        List<Byte> result = new ArrayList<>();
        if (serializerNames == null) {
            return result;
        }
        for (String serializerName : serializerNames) {
            ProtocolMessageSerializerEnum serializer = ProtocolMessageSerializerEnum.getEnumByValue(
                    normalizeSerializer(serializerName));
            if (serializer != null) {
                byte key = (byte) serializer.getKey();
                if (!result.contains(key)) {
                    result.add(key);
                }
            }
        }
        return result;
    }

    public static Byte selectFirstCommonByte(List<Byte> preferred, List<Byte> supported) {
        if (preferred == null || supported == null) {
            return null;
        }
        Set<Byte> supportedSet = new LinkedHashSet<>(supported);
        for (Byte value : preferred) {
            if (value != null && supportedSet.contains(value)) {
                return value;
            }
        }
        return null;
    }

    public static String joinSerializers(List<String> serializers) {
        return String.join(",", serializers == null ? Collections.<String>emptyList() : serializers);
    }

    public static String joinProtocolVersions(List<Byte> versions) {
        List<String> values = new ArrayList<>();
        if (versions != null) {
            for (Byte version : versions) {
                if (version != null) {
                    values.add(Byte.toString(version));
                }
            }
        }
        return String.join(",", values);
    }

    public static List<String> parseSerializers(String value) {
        if (value == null || value.trim().isEmpty()) {
            return new ArrayList<>();
        }
        List<String> result = new ArrayList<>();
        for (String item : value.split(",")) {
            String serializer = normalizeSerializer(item);
            if (serializer != null && !result.contains(serializer)) {
                result.add(serializer);
            }
        }
        return result;
    }

    public static List<Byte> parseProtocolVersions(String value) {
        List<Byte> result = new ArrayList<>();
        if (value == null || value.trim().isEmpty()) {
            return result;
        }
        for (String item : value.split(",")) {
            try {
                byte version = Byte.parseByte(item.trim());
                if (!result.contains(version)) {
                    result.add(version);
                }
            } catch (NumberFormatException ignored) {
                // 忽略注册中心中的非法版本值。
            }
        }
        return result;
    }

    private static Set<String> normalizeSerializers(List<String> values) {
        Set<String> result = new LinkedHashSet<>();
        if (values != null) {
            for (String value : values) {
                String serializer = normalizeSerializer(value);
                if (serializer != null) {
                    result.add(serializer);
                }
            }
        }
        return result;
    }

    private static String normalizeSerializer(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        return ProtocolMessageSerializerEnum.getEnumByValue(normalized) == null ? null : normalized;
    }
}
