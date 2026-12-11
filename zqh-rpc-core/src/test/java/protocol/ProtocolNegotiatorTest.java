package protocol;

import config.RpcConfig;
import model.ServiceMetaInfo;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class ProtocolNegotiatorTest {

    @Test
    public void shouldSelectClientPreferenceFromProviderCapabilities() {
        RpcConfig config = new RpcConfig();
        config.setSerializer("json");
        config.setSupportedSerializers(Arrays.asList("jdk", "json", "kryo"));

        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setSupportedSerializers(Arrays.asList("hessian", "json"));
        provider.setSupportedProtocolVersions(Collections.singletonList((byte) 1));

        List<String> common = ProtocolNegotiator.getCommonSerializers(
                ProtocolNegotiator.getClientPreferredSerializers(config),
                provider.getSupportedSerializers());

        Assert.assertEquals(Collections.singletonList("json"), common);
        Assert.assertTrue(ProtocolNegotiator.isCompatible(config, provider));
    }

    @Test
    public void shouldRejectProviderWithoutCommonCapability() {
        RpcConfig config = new RpcConfig();
        config.setSupportedSerializers(Arrays.asList("json", "kryo"));

        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setSupportedSerializers(Collections.singletonList("hessian"));
        provider.setSupportedProtocolVersions(Collections.singletonList((byte) 2));

        Assert.assertFalse(ProtocolNegotiator.isCompatible(config, provider));
    }

    @Test
    public void shouldSupportNacosMetadataRoundTrip() {
        List<String> serializers = Arrays.asList("json", "hessian");
        List<Byte> versions = Arrays.asList((byte) 1, (byte) 2);

        Assert.assertEquals(serializers, ProtocolNegotiator.parseSerializers(
                ProtocolNegotiator.joinSerializers(serializers)));
        Assert.assertEquals(versions, ProtocolNegotiator.parseProtocolVersions(
                ProtocolNegotiator.joinProtocolVersions(versions)));
    }

    @Test
    public void shouldOptimisticallySupportLegacyProviderMetadata() {
        RpcConfig config = new RpcConfig();
        ServiceMetaInfo legacyProvider = new ServiceMetaInfo();

        Assert.assertTrue(ProtocolNegotiator.isCompatible(config, legacyProvider));
    }

    @Test(expected = IllegalArgumentException.class)
    public void shouldReserveVersionTwoForProtobufProtocol() {
        RpcConfig config = new RpcConfig();
        config.setSupportedProtocolVersions(Collections.singletonList((byte) 2));
        ProtocolNegotiator.getSupportedProtocolVersions(config);
    }
}
