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

CHUNK_BITMAP_FORMAT = '!B'
# |1 byte for chunk bitmap|