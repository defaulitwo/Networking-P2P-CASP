import struct
from config import PROTOCOL_ID, PROTOCOL_VERSION
from protocol import HEADER_FORMAT, HEADER_SIZE, PEER_DATA_FORMAT
from common import PeerState

def serializeHeader(message_type: int, peer_id: int, payload_length: int, seq_num: int = 0) -> bytes:
    return struct.pack(
        HEADER_FORMAT,
        PROTOCOL_ID,
        PROTOCOL_VERSION,
        int(message_type),
        seq_num,
        peer_id,
        payload_length,
    )

def deserializeHeader(data: bytes) -> tuple:
    # Returns: (proto_id, version, message_type, seq_num, peer_id, payload_length)
    return struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])

def serializePeerData(peer: PeerState) -> bytes:
    ip = [int(x) for x in peer.addr[0].split('.')]
    return struct.pack(PEER_DATA_FORMAT, peer.id, ip[0], ip[1], ip[2], ip[3], peer.addr[1])

def deserializePeerData(unpacked_tuple: tuple) -> PeerState:
    peer_id = unpacked_tuple[0]
    ip_address = f'{unpacked_tuple[1]}.{unpacked_tuple[2]}.{unpacked_tuple[3]}.{unpacked_tuple[4]}'
    port_number = unpacked_tuple[5]
    return PeerState(peer_id, (ip_address, port_number))