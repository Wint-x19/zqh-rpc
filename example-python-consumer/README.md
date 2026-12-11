# Python V2 consumer

Wheel-RPC V2 的 `.proto` 是开发期契约，不会在每次 RPC 请求中传输。

```bash
cd example-python-consumer
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m grpc_tools.protoc \
  -I ../zqh-rpc-protocol/src/main/proto \
  --python_out=generated \
  ../zqh-rpc-protocol/src/main/proto/wheel_rpc_v2.proto

python -m grpc_tools.protoc \
  -I ../example-common/src/main/proto \
  --python_out=generated \
  ../example-common/src/main/proto/user_service.proto
```

先运行 Java 的 `provider.ProtobufProviderExample`，再运行：

```bash
python consumer.py
```

客户端使用和 Java 完全一致的 17 字节大端协议头，请求体是 `RpcRequestEnvelope`
的 Protobuf Binary，其 `payload` 是 `GetUserRequest` 的 Protobuf Binary。
