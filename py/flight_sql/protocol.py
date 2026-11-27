from google.protobuf.any_pb2 import Any

def pack_message(message) -> bytes:
    envelope = Any()
    envelope.Pack(message)
    return envelope.SerializeToString()


def unpack_message(payload: bytes, message_type):
    envelope = Any()
    envelope.ParseFromString(payload)

    message = message_type()

    if not envelope.Unpack(message):
        raise ValueError("Unexpected message type")

    return message