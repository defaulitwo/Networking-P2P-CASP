import struct
from enum import IntEnum, auto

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
    
HEADER_FORMAT = '!BBH'
# |message type|peer id|payload length|
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

PEER_DATA_FORMAT = '!BBBBBH'
# |peer id|1st ip quartet|2nd ip quartet|3rd ip quartet|4th ip quartet|port number|

CHUNK_BITMAP_FORMAT = '!32s'
# |32 bytes for chunk bitmap|

CHUNK_REQ_FORMAT = '!B'
# |1 byte chunk number|

CHUNK_DATA_FORMAT = '!B128s32s'
# |1 byte chunk number|128 bytes chunk data|32 bytes chunk SHA-256 hash|