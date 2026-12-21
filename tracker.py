import socket
from config import *
from serialization import *
from protocol import *
from common import *
import random
import hashlib
import threading
import time
from peer import Peer

LOG = False

random.seed(RANDOM_SEED)

def create_random_binary_file(size_in_bytes) -> bytes:
    return random.randbytes(size_in_bytes)

def chunk_file(file, chunk_size) -> list[tuple[bytes, bytes]]:
    chunks: list[tuple[bytes, bytes]] = []
    for chunk_number in range(FILE_SIZE // chunk_size):
        bytechunk = file[chunk_number * chunk_size : chunk_number*chunk_size + chunk_size]
        chunk_hash = hashlib.sha256(bytechunk).digest()
        chunks.append((chunk_hash, bytechunk))
        # print(f"Chunk {chunk_number} created: {chunk_hash} ({len(bytechunk)} bytes)")
    return chunks

class Tracker():
    def __init__(self, addr=None) -> None:
        # s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # s.bind(SERVER_ADDR)

        # print(f"(Server) Socket bound to {s.getsockname()}")

        # self.online_peers: list[PeerState] = []
        # self.LAST_PEER_ID = 0
        
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if addr is None:
            self.sock.bind(SERVER_ADDR)
        else:
            self.sock.bind(addr)
        print(f"(Server) Socket bound to {self.sock.getsockname()}")
        
        self.online_peers: dict[int, PeerState] = dict()
        # online_peers will be accessed by multiple threads, so a lock is required for mutual exclusion
        self.online_peers_lock = threading.Lock()
        
        self.last_peer_id = 0
    
    def start(self):
        recieve_thread = threading.Thread(target=self.receive_handler)
        recieve_thread.start()
        
        measure_rtts_worker = threading.Thread(target=self.measure_rtts_task)
        measure_rtts_worker.start()
        
        # seed peer initialization
        random_file = create_random_binary_file(FILE_SIZE)
        chunks = chunk_file(random_file, CHUNK_SIZE)
        
        seed_peer = Peer()
        chunk_id = 0
        for chunk in chunks:
            new_chunk = Chunk(chunk_id, chunk[1])
            seed_peer.chunks_by_id[chunk_id] = new_chunk
            seed_peer.chunks_by_hash[chunk[0]] = new_chunk
            chunk_id += 1
        
        seed_peer.this_peer.chunk_bitmap = bytearray(b"\xff" * 32)
        
        seed_peer.start()
    
    def request_response_handler(self, received_data, addr):
        message_type, peer_id, payload_length = deserializeHeader(received_data[:HEADER_SIZE])
        payload_data = received_data[HEADER_SIZE:]
        match message_type:
            case MessageType.REGISTER_REQ:
                peer_already_exists = False
                peer_id = 0
                for peer in list(self.online_peers.values()):
                    if peer.addr == addr:
                        peer_already_exists = True
                        peer_id = peer.id
                        break;
                if not peer_already_exists:
                    self.last_peer_id += 1
                    peer_id = self.last_peer_id
                    self.online_peers[peer_id] = PeerState(self.last_peer_id, addr)
                    print(f'New peer added {addr}')
                # print(ONLINE_PEERS)
                data = serializeHeader(MessageType.REGISTER_ACK, peer_id, 0)
                self.sock.sendto(data, addr)
                
            case MessageType.PEER_ID_REQ:
                header = serializeHeader(MessageType.PEER_ID_DATA, 0, 0)
                payload = bytes()
                for peer in list(self.online_peers.values()):
                    payload += serializePeerData(peer)
                data = header + payload
                self.sock.sendto(data, addr)
                
            case MessageType.HEARTBEAT_ACK:
                with self.online_peers_lock:
                    current_time = time.monotonic()
                    peer = self.online_peers.get(peer_id)
                    if peer is not None:
                        peer.last_rtt = current_time - peer.last_heartbeat_req_time
                        peer.last_heartbeat_answered = True
                        peer.consecutive_heartbeats_unanswered = 0
    
    def receive_handler(self):
        while True:
            try:
                data, addr = self.sock.recvfrom(MTU_LIMIT)
                # create worker thread once data is recieved to handle it
                requestWorker = threading.Thread(target=self.request_response_handler, args=(data, addr))
                requestWorker.start()
            except TimeoutError:
                pass
            
    def measure_rtts_task(self):
        while True:
            # send heartbeat requests to peers
            header_data = serializeHeader(MessageType.HEARTBEAT_REQ, 0, 0)
            with self.online_peers_lock:
                for peer in self.online_peers.values():
                    self.sock.sendto(header_data, peer.addr)
                    peer.last_heartbeat_req_time = time.monotonic()
                    if not peer.last_heartbeat_answered:
                        peer.consecutive_heartbeats_unanswered += 1
                    peer.last_heartbeat_answered = False
                    self.log(f'sent peer {peer.id} heartbeat request')
            
            time.sleep(MEASURE_RTT_INTERVAL)
            
            # dead peer detection and removal
            unresponsive_peers = []
            with self.online_peers_lock:
                for peer_id in self.online_peers.keys():
                    if self.online_peers[peer_id].consecutive_heartbeats_unanswered >= MAX_CONSECUTIVE_HEARTBEATS_UNANSWERED:
                        unresponsive_peers.append(peer_id)
                for peer_id in unresponsive_peers:
                    del self.online_peers[peer_id]
                    self.log(f'peer {peer_id} removed, {MAX_CONSECUTIVE_HEARTBEATS_UNANSWERED} or more consecutive unanswered heartbeats')
    
    def log(self, text):
        if LOG: print(f'(tracker): {text}')
        
if __name__ == '__main__':
    tracker = Tracker()
    tracker.start()