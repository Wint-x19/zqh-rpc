# Python Protobuf consumer

Wheel-RPC Protobuf 跨语言模式的 `.proto` 是开发期契约，不会在每次 RPC 请求中传输。

```bash
cd example-python-consumer
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m grpc_tools.protoc \
  -I ../zqh-rpc-protocol/src/main/proto \
  --python_out=generated \
  ../zqh-rpc-protocol/src/main/proto/wheel_rpc.proto

python -m grpc_tools.protoc \
  -I ../example-common/src/main/proto \
  --python_out=generated \
  ../example-common/src/main/proto/user_service.proto
```

先运行 Java 的 `provider.ProtobufProviderExample`，再运行：

```bash
python consumer.py
```

客户端使用和 Java 完全一致的 16 字节对齐大端协议头（版本号为 `1`，`version` 与 `type` 合并占 1 字节，`bodyLength` 位于偏移 4，`requestId` 位于偏移 8），请求体是 `RpcRequestEnvelope` 的 Protobuf Binary，其 `payload` 是 `GetUserRequest` 的 Protobuf Binary。
