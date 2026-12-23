import struct
from enum import IntEnum, auto
from config import CHUNK_SIZE

class MessageType(IntEnum):
    REGISTER_REQ = auto()
    REGISTER_ACK = auto()
    PEER_ID_REQ = auto()
    PEER_ID_DATA = auto()
    HEARTBEAT_REQ = auto()
    HEARTBEAT_ACK = auto()
    CHUNK_BITMAP = auto()
    CHUNK_REQ = auto()
    CHUNK_DATA = auto()
    MAP_COMPLETE = auto()

# 12-byte binary header (<= 16 bytes):
# Protocol_ID (2B) | Version (1B) | Message_Type (1B) | Sequence_Num (4B) | Peer_ID (2B) | Payload_Length (2B)
HEADER_FORMAT = '!HBBIHH'
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

# Peer_ID (2B) | IPv4 (4B) | Port (2B) = 8 bytes
PEER_DATA_FORMAT = '!HBBBBH'

CHUNK_BITMAP_FORMAT = '!32s'
CHUNK_REQ_FORMAT = '!B'
CHUNK_DATA_FORMAT = f'!B{CHUNK_SIZE}s32s'
MAP_COMPLETE_FORMAT = '!32s'  # Full assembled file SHA-256 digest