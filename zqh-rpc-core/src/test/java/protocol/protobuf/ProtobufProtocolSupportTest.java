package protocol.protobuf;

import model.ServiceMetaInfo;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class ProtobufProtocolSupportTest {

    @Test
    public void shouldPublishAndCheckProtobufCapabilities() {
        ServiceMetaInfo provider = new ServiceMetaInfo();
        Assert.assertFalse(ProtobufProtocolSupport.isCompatible(provider));

        ProtobufProtocolSupport.applyProviderCapabilities(provider);
        Assert.assertTrue(ProtobufProtocolSupport.isCompatible(provider));
        Assert.assertEquals("wheel-rpc-protobuf",
                ProtobufProtocolSupport.join(provider.getSupportedWireProtocols()));

        provider.setSupportedPayloadCodecs(Arrays.asList("proto-json"));
        Assert.assertFalse(ProtobufProtocolSupport.isCompatible(provider));
    }

    @Test
    public void shouldRoundTripRegistryMetadata() {
        Assert.assertEquals(
                Arrays.asList("protobuf-binary", "proto-json"),
                ProtobufProtocolSupport.parse(" protobuf-binary,PROTO-JSON "));
    }
}
