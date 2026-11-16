import struct
from enum import Enum, auto

class MessageType(Enum):
    REGISTER_REQ = auto()
    REGISTER_ACK = auto()
    PEER_ID_REQ = auto()
    PEER_ID_DATA = auto()
    
HEADER_FORMAT = "!BBH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
PEER_DATA_FORMAT = "!BBBBBH"