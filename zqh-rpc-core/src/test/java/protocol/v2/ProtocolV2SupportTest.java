package protocol.v2;

import model.ServiceMetaInfo;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class ProtocolV2SupportTest {

    @Test
    public void shouldPublishAndCheckV2Capabilities() {
        ServiceMetaInfo provider = new ServiceMetaInfo();
        Assert.assertFalse(ProtocolV2Support.isCompatible(provider));

        ProtocolV2Support.applyProviderCapabilities(provider);
        Assert.assertTrue(ProtocolV2Support.isCompatible(provider));
        Assert.assertEquals("wheel-rpc-v2",
                ProtocolV2Support.join(provider.getSupportedWireProtocols()));

        provider.setSupportedPayloadCodecs(Arrays.asList("proto-json"));
        Assert.assertFalse(ProtocolV2Support.isCompatible(provider));
    }

    @Test
    public void shouldRoundTripRegistryMetadata() {
        Assert.assertEquals(
                Arrays.asList("protobuf-binary", "proto-json"),
                ProtocolV2Support.parse(" protobuf-binary,PROTO-JSON "));
    }
}
