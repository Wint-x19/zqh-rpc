package protocol;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.List;

/**
 * 建立 TCP 长连接时客户端声明的协议能力。
 * 该消息使用固定二进制编码，不依赖待协商的序列化器。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ProtocolNegotiationRequest {

    private List<Byte> protocolVersions = new ArrayList<>();

    private List<Byte> serializers = new ArrayList<>();
}
