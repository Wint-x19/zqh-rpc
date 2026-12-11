package com.example.zqhrpcspringstarter;

import anntation.EnableRpc;
import bootstrap.RpcConsumerBootstrap;
import bootstrap.RpcInitBootstrap;
import bootstrap.RpcProviderBootstrap;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.Import;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZqhRpcSpringStarterApplicationTests {

    @Test
    void enableRpcImportsRequiredBootstraps() throws Exception {
        Import importAnnotation = EnableRpc.class.getAnnotation(Import.class);
        assertTrue(Arrays.asList(importAnnotation.value()).contains(RpcInitBootstrap.class));
        assertTrue(Arrays.asList(importAnnotation.value()).contains(RpcProviderBootstrap.class));
        assertTrue(Arrays.asList(importAnnotation.value()).contains(RpcConsumerBootstrap.class));
        assertEquals(Boolean.TRUE,
                EnableRpc.class.getMethod("needServer").getDefaultValue());
    }

}
