package protocol;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 服务端返回的连接能力协商结果。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ProtocolNegotiationResponse {

    private boolean accepted;

    private byte protocolVersion;

    private byte serializer;

    private String message;
}
