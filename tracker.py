import socket
from config import *
from serialization import *
from protocol import *
from common import *
import random
import hashlib

random.seed(RANDOM_SEED)

def create_random_binary_file(size_in_bytes) -> bytes:
    return random.randbytes(size_in_bytes)

def chunk_file(file, chunk_size) -> list[tuple[str, bytes]]:
    chunks: list[tuple[str, bytes]] = []
    for chunk_number in range(FILE_SIZE // chunk_size):
        bytechunk = file[chunk_number * chunk_size : chunk_number*chunk_size + chunk_size]
        chunk_hash = hashlib.sha256(bytechunk).hexdigest()
        chunks.append((chunk_hash, bytechunk))
        print(f"Chunk {chunk_number} created: {chunk_hash} ({len(bytechunk)} bytes)")
    return chunks


s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(SERVER_ADDR)

print(f"(Server) Socket bound to {s.getsockname()}")

ONLINE_PEERS: list[PeerState] = []
LAST_PEER_ID = 0

def main():
    global LAST_PEER_ID
    while True:
        data, addr = s.recvfrom(MTU_LIMIT)
        ip_addr, port = addr
        message_type, peer_id, payload_length = deserializeHeader(data)
        match message_type:
            case MessageType.REGISTER_REQ:
                peer_already_exists = False
                peer_id = 0
                for peer in ONLINE_PEERS:
                    if peer.addr == addr:
                        peer_already_exists = True
                        peer_id = peer.id
                        break;
                if not peer_already_exists:
                    LAST_PEER_ID += 1
                    peer_id = LAST_PEER_ID
                    ONLINE_PEERS.append(PeerState(LAST_PEER_ID, (ip_addr, port)))
                    print(f'New peer added {addr}')
                print(ONLINE_PEERS)
                data = serializeHeader(MessageType.REGISTER_ACK, peer_id, 0)
                s.sendto(data, addr)
                
            case MessageType.PEER_ID_REQ:
                header = serializeHeader(MessageType.PEER_ID_DATA, 0, 0)
                payload = bytes()
                for peer in ONLINE_PEERS:
                    payload += serializePeerData(peer)
                data = header + payload
                s.sendto(data, addr)
                
main()