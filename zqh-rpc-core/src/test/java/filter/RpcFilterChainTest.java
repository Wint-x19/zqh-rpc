package filter;

import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class RpcFilterChainTest {

    @Test
    public void shouldWrapTerminalInDeclaredOrder() throws Exception {
        StringBuilder order = new StringBuilder();
        RpcFilter<String, String> first = (context, chain) -> {
            order.append("1>");
            String result = chain.proceed(context);
            order.append("<1");
            return result;
        };
        RpcFilter<String, String> second = (context, chain) -> {
            order.append("2>");
            String result = chain.proceed(context);
            order.append("<2");
            return result;
        };

        String result = RpcFilterChain.of(
                Arrays.asList(first, second),
                context -> {
                    order.append("invoke");
                    return context;
                }).proceed("ok");

        Assert.assertEquals("ok", result);
        Assert.assertEquals("1>2>invoke<2<1", order.toString());
    }
}
