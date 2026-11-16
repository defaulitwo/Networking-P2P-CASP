import socket
from enum import IntEnum, auto
import asyncio
from config import *
from serialization import *
from common import *

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("localhost", 0))
s.setblocking(False)

print(f"Socket bound to {s.getsockname()}")

ONLINE_PEERS: list[Peer] = []
THIS_PEER = Peer(0, s.getsockname()[0], s.getsockname()[1])

class PeerState(IntEnum):
    UNREGISTERED = auto()
    REGISTERED_PEERS_UNKNOWN = auto()
    REGISTERED_PEERS_KNOWN = auto()
    
CURRENT_STATE = PeerState.UNREGISTERED

async def register():
    global CURRENT_STATE
    global THIS_PEER
    try:
        async with asyncio.timeout(3):
            loop = asyncio.get_running_loop()
            data = serializeHeader(MessageType.REGISTER_REQ, 0, 0)
            await loop.sock_sendto(s, data, SERVER)
            response_data, _ = await loop.sock_recvfrom(s, MTU_LIMIT)
            message_type, peer_id, payload_length = deserializeHeader(response_data)
            if message_type == MessageType.REGISTER_ACK:
                THIS_PEER.peer_id = peer_id
        return True
    except TimeoutError:
        print("Peer registration timed out.")
        return False

async def getPeers():
    global CURRENT_STATE
    global THIS_PEER
    try:
        async with asyncio.timeout(3):
            loop = asyncio.get_running_loop()
            data = serializeHeader(MessageType.PEER_ID_REQ, 0, 0)
            await loop.sock_sendto(s, data, SERVER)
            response_data, _ = await loop.sock_recvfrom(s, MTU_LIMIT)
            message_type, peer_id, payload_length = deserializeHeader(response_data)
            if message_type == MessageType.PEER_ID_DATA:
                for peer_data in struct.iter_unpack(PEER_DATA_FORMAT, response_data[HEADER_SIZE:]):
                    ONLINE_PEERS.append(deserializePeerData(peer_data))
                print(ONLINE_PEERS)
        return True
    except TimeoutError:
        print("Fetching peers timed out")
        return False

async def main():
    global CURRENT_STATE
    while True:
        match CURRENT_STATE:
            case PeerState.UNREGISTERED:
                if await register():
                    CURRENT_STATE = PeerState.REGISTERED_PEERS_UNKNOWN
            case PeerState.REGISTERED_PEERS_UNKNOWN:
                if await getPeers():
                    CURRENT_STATE = PeerState.REGISTERED_PEERS_KNOWN
            case PeerState.REGISTERED_PEERS_KNOWN:
                pass
            
asyncio.run(main())