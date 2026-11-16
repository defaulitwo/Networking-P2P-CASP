import socket
from config import *
from serialization import *
from protocol import *
from common import *

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(SERVER)

print(f"(Server) Socket bound to {s.getsockname()}")

ONLINE_PEERS: list[Peer] = []
LAST_PEER_ID = 0

def main():
    global LAST_PEER_ID
    while True:
        data, addr = s.recvfrom(MTU_LIMIT)
        ip_addr, port = addr
        message_type, peer_id, payload_length = deserializeHeader(data)
        match message_type:
            case MessageType.REGISTER_REQ.value:
                peer_already_exists = False
                peer_id = 0
                for peer in ONLINE_PEERS:
                    if peer.ip_address == ip_addr and peer.port_number == port:
                        peer_already_exists = True
                        peer_id = peer.peer_id
                        break;
                if not peer_already_exists:
                    LAST_PEER_ID += 1
                    peer_id = LAST_PEER_ID
                    ONLINE_PEERS.append(Peer(LAST_PEER_ID, ip_addr, port))
                    print(f'New peer added {addr}')
                print([peer.port_number for peer in ONLINE_PEERS])
                data = serializeHeader(MessageType.REGISTER_ACK.value, peer_id, 0)
                s.sendto(data, addr)
                
            case MessageType.PEER_ID_REQ.value:
                header = serializeHeader(MessageType.PEER_ID_DATA.value, 0, 0)
                payload = bytes()
                for peer in ONLINE_PEERS:
                    payload += serializePeerData(peer)
                data = header + payload
                s.sendto(data, addr)
                
main()