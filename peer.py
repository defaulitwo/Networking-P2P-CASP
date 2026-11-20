import socket
import threading
from config import *
from serialization import *
from common import *
from custom_threads import *
import time
import heapq

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(('127.0.0.1', 0)) # 0 for ephermal port
sock.settimeout(TIMEOUT)

print(f'socket bound to {sock.getsockname()}')

THIS_PEER = PeerState(0, sock.getsockname())

ONLINE_PEERS: dict[int, PeerState] = dict()
ONLINE_PEERS_LOCK = threading.Lock()

PEER_PQ = []

def request_response_handler(received_data, addr):
    message_type, peer_id, payload_length = deserializeHeader(received_data[:HEADER_SIZE])
    payload_data = received_data[HEADER_SIZE:]
    
    match message_type:
        case MessageType.PEER_ID_DATA:
            if addr == SERVER_ADDR:
                with ONLINE_PEERS_LOCK:
                    for peer_data in struct.iter_unpack(PEER_DATA_FORMAT, payload_data):
                        peer = deserializePeerData(peer_data)
                        if peer.id != THIS_PEER.id and not peer.id in ONLINE_PEERS:
                            ONLINE_PEERS[peer.id] = PeerState(peer.id, peer.addr)
        
        case MessageType.HEARTBEAT_REQ:
            header_data = serializeHeader(MessageType.HEARTBEAT_ACK, THIS_PEER.id, 0)
            sock.sendto(header_data, addr)
            
        case MessageType.HEARTBEAT_ACK:
            with ONLINE_PEERS_LOCK:
                current_time = time.monotonic()
                peer = ONLINE_PEERS.get(peer_id)
                if peer is not None:
                    peer.last_rtt = current_time - peer.last_hearbeat_req_time
                    peer.last_heartbeat_answered = True
                    peer.consecutive_heartbeats_unanswered = 0
                    
        case MessageType.CHUNK_REQ:
            pass
        
        case MessageType.CHUNK_DATA:
            pass

def receive_handler():
    while True:
        try:
            data, addr = sock.recvfrom(MTU_LIMIT)
            # create worker thread to handle recieved data
            requestWorker = threading.Thread(target=request_response_handler, args=(data, addr))
            requestWorker.start()
        except TimeoutError:
            pass

def update_peers_task():
    while True:
        header_data = serializeHeader(MessageType.PEER_ID_REQ, THIS_PEER.id, 0)
        print('requesting peer list from tracker')
        sock.sendto(header_data, SERVER_ADDR)
        
        time.sleep(UPDATE_PEERS_INTERVAL)

def measure_rtts_task():
    global PEER_PQ
    while True:
        header_data = serializeHeader(MessageType.HEARTBEAT_REQ, THIS_PEER.id, 0)
        with ONLINE_PEERS_LOCK:
            for peer in ONLINE_PEERS.values():
                sock.sendto(header_data, peer.addr)
                peer.last_hearbeat_req_time = time.monotonic()
                if not peer.last_heartbeat_answered:
                    peer.consecutive_heartbeats_unanswered += 1
                peer.last_heartbeat_answered = False
                print(f'sent peer {peer} heartbeat request')
        
        time.sleep(MEASURE_RTT_INTERVAL)
        
        with ONLINE_PEERS_LOCK:
            PEER_PQ = list(ONLINE_PEERS.values())
            
        heapq.heapify(PEER_PQ)
        
        print(PEER_PQ)

def request_chunks_task():
    while True:
        pass

def main():
    global THIS_PEER
    # attempt to register peer with tracker
    while True:
        try:
            header = serializeHeader(MessageType.REGISTER_REQ, 0, 0)
            sock.sendto(header, SERVER_ADDR)
            response_data, addr = sock.recvfrom(MTU_LIMIT)
            if addr == SERVER_ADDR:
                message_type, peer_id, payload_length = deserializeHeader(response_data)
                if message_type == MessageType.REGISTER_ACK:
                    THIS_PEER.id = peer_id
                    break
        except TimeoutError:
            print("timed out registering with tracker")
    # registered successfully
    sock.settimeout(None)
    
    recieve_thread = threading.Thread(target=receive_handler)
    recieve_thread.start()

    update_peers_worker = threading.Thread(target=update_peers_task)
    update_peers_worker.start()
    
    measure_rtts_worker = threading.Thread(target=measure_rtts_task)
    measure_rtts_worker.start()

main()