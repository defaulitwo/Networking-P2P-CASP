import struct
from protocol import *
from common import *

def serializeHeader(message_type, peer_id, payload_length) -> bytes:
    return struct.pack(HEADER_FORMAT, message_type, peer_id, payload_length)

def deserializeHeader(data) -> tuple:
    return struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])

def serializePeerData(peer: PeerState) -> bytes:
    ip_addr = peer.addr[0]
    port_number = peer.addr[1]
    ip = list(map(lambda x: int(x), ip_addr.split('.')))
    return struct.pack(PEER_DATA_FORMAT, peer.peer_id, ip[0], ip[1], ip[2], ip[3], port_number)

def deserializePeerData(data) -> PeerState:
    peer_id = data[0]
    ip_address = f'{data[1]}.{data[2]}.{data[3]}.{data[4]}'
    port_number = data[5]
    return PeerState(peer_id, (ip_address, port_number), 0)