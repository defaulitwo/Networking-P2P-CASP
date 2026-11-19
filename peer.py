import socket
from enum import IntEnum, auto
import threading
from config import *
from serialization import *
from common import *
from custom_threads import *
import time

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(('localhost', 0))
s.settimeout(TIMEOUT)

print(f'socket bound to {s.getsockname()}')

ONLINE_PEERS: list[PeerState] = []
ONLINE_PEERS_LOCK = threading.Lock()
THIS_PEER = PeerState(0, (s.getsockname()[0], s.getsockname()[1]), 0)

PEER_LIST_UPDATED = threading.Event()

def request_response_handler(received_data, addr):
    message_type, peer_id, payload_length = deserializeHeader(received_data[:HEADER_SIZE])
    payload_data = received_data[HEADER_SIZE:]
    
    match message_type:
        case MessageType.PEER_ID_DATA:
            with ONLINE_PEERS_LOCK:
                ONLINE_PEERS.clear()
                for peer_data in struct.iter_unpack(PEER_DATA_FORMAT, payload_data):
                    peer = deserializePeerData(peer_data)
                    if peer.peer_id != THIS_PEER.peer_id:
                        ONLINE_PEERS.append(peer)
            PEER_LIST_UPDATED.set()
        
        case MessageType.HEARTBEAT_REQ:
            header_data = serializeHeader(MessageType.HEARTBEAT_ACK, THIS_PEER.peer_id, 0)
            s.sendto(header_data, addr)
            
        case MessageType.HEARTBEAT_ACK:
            with ONLINE_PEERS_LOCK:
                current_time = time.monotonic()
                for peer in ONLINE_PEERS:
                    if peer.peer_id == peer_id:
                        peer.last_rtt = current_time - peer.last_hearbeat_req_time
                        print(peer.last_rtt)
                        # peer.last_heartbeat_responded = True

def receive_handler():
    while True:
        try:
            data, addr = s.recvfrom(MTU_LIMIT)
            requestWorker = threading.Thread(target=request_response_handler, args=(data, addr))
            requestWorker.start()
        except TimeoutError:
            pass
        
def sendHandler():
    global THIS_PEER
    while True:
        # update local peer list
        header_data = serializeHeader(MessageType.PEER_ID_REQ, THIS_PEER.peer_id, 0)
        print('requesting peer list from tracker')
        s.sendto(header_data, SERVER)
        # measure RTTs of all peers
        header_data = serializeHeader(MessageType.HEARTBEAT_REQ, THIS_PEER.peer_id, 0)
        with ONLINE_PEERS_LOCK:
            for peer in ONLINE_PEERS:
                peer.last_hearbeat_req_time = time.monotonic()
                s.sendto(header_data, peer.addr)
                print(f'sent peer {peer} hearbeat request')
                
        # if not PEER_LIST_UPDATED.wait(timeout=TIMEOUT):
        #     print("failed to retrieve peer list")
        
        time.sleep(TTL_MAX_WAIT)
        # sort peers by TTL
        with ONLINE_PEERS_LOCK:
            ONLINE_PEERS.sort(key=lambda x: x.last_rtt)
            
        print(ONLINE_PEERS)

def main():
    global THIS_PEER
    # attempt to register peer with tracker
    while True:
        try:
            header = serializeHeader(MessageType.REGISTER_REQ, 0, 0)
            s.sendto(header, SERVER)
            message_type, peer_id, payload_length = deserializeHeader(s.recv(MTU_LIMIT))
            if message_type == MessageType.REGISTER_ACK:
                THIS_PEER.peer_id = peer_id
                break
        except TimeoutError:
            print("timed out registering with tracker")
    # registered successfully
    s.settimeout(None)
    recieve_thread = threading.Thread(target=receive_handler)
    recieve_thread.start()

    send_thread = threading.Thread(target=sendHandler)
    send_thread.start()

main()