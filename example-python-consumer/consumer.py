import os
import socket
import struct
import time

from generated import user_service_pb2
from generated import wheel_rpc_v2_pb2


MAGIC = 1
VERSION_V2 = 2
CODEC_PROTOBUF_BINARY = 4
TYPE_REQUEST = 0
TYPE_RESPONSE = 1
STATUS_OK = 20
MAX_BODY_LENGTH = 8 * 1024 * 1024
HEADER = struct.Struct(">BBBBBqI")


def receive_exact(connection, length):
    chunks = bytearray()
    while len(chunks) < length:
        chunk = connection.recv(length - len(chunks))
        if not chunk:
            raise ConnectionError("RPC connection closed before a complete frame arrived")
        chunks.extend(chunk)
    return bytes(chunks)


def get_user(host, port, name):
    method_descriptor = user_service_pb2.DESCRIPTOR \
        .services_by_name["UserService"].methods_by_name["GetUser"]
    business_request = user_service_pb2.GetUserRequest(name=name)
    envelope = wheel_rpc_v2_pb2.RpcRequestEnvelope(
        service=method_descriptor.containing_service.full_name,
        method=method_descriptor.name,
        request_type=method_descriptor.input_type.full_name,
        payload=business_request.SerializeToString(),
        schema_version="1",
    )
    body = envelope.SerializeToString()
    if len(body) > MAX_BODY_LENGTH:
        raise ValueError("RPC request body exceeds 8 MiB")

    request_id = time.time_ns() & ((1 << 63) - 1)
    header = HEADER.pack(
        MAGIC,
        VERSION_V2,
        CODEC_PROTOBUF_BINARY,
        TYPE_REQUEST,
        STATUS_OK,
        request_id,
        len(body),
    )

    with socket.create_connection((host, port), timeout=5) as connection:
        connection.sendall(header + body)
        response_header = receive_exact(connection, HEADER.size)
        magic, version, codec, message_type, status, response_id, body_length = \
            HEADER.unpack(response_header)
        if magic != MAGIC or version != VERSION_V2 or codec != CODEC_PROTOBUF_BINARY:
            raise ValueError("received an incompatible Wheel-RPC V2 frame")
        if message_type != TYPE_RESPONSE or response_id != request_id:
            raise ValueError("received an unmatched Wheel-RPC V2 response")
        if body_length > MAX_BODY_LENGTH:
            raise ValueError("RPC response body exceeds 8 MiB")

        response_envelope = wheel_rpc_v2_pb2.RpcResponseEnvelope()
        response_envelope.ParseFromString(receive_exact(connection, body_length))
        if status != STATUS_OK or response_envelope.status != \
                wheel_rpc_v2_pb2.RpcResponseEnvelope.OK:
            raise RuntimeError(
                f"RPC failed ({response_envelope.status}): {response_envelope.message}"
            )
        if response_envelope.response_type != method_descriptor.output_type.full_name:
            raise TypeError(f"unexpected response type: {response_envelope.response_type}")
        if response_envelope.schema_version != "1":
            raise TypeError(f"unexpected schema version: {response_envelope.schema_version}")

        response = user_service_pb2.GetUserResponse()
        response.ParseFromString(response_envelope.payload)
        return response


if __name__ == "__main__":
    rpc_host = os.getenv("WHEEL_RPC_HOST", "127.0.0.1")
    rpc_port = int(os.getenv("WHEEL_RPC_PORT", "8087"))
    result = get_user(rpc_host, rpc_port, "python-client")
    print(f"V2 response: {result.name}")
