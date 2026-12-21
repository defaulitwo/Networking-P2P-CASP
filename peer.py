import socket
import threading
from hashlib import sha256
from config import *
from serialization import *
from common import *
import time
import heapq

LOG = True

class Peer:
    def __init__(self, addr = None) -> None:
        self.online_peers: dict[int, PeerState] = dict()
        # online_peers will be accessed by multiple threads, so a lock is required for mutual exclusion
        self.online_peers_lock = threading.Lock()
        
        self.chunks_by_id: dict[int, Chunk] = dict()
        self.chunks_by_hash: dict[bytes, Chunk] = dict()
        
        self.peer_pq = []
        self.peer_pq_lock = threading.Lock()
        
        self.bitmap_lock = threading.Lock()
        self.current_window_start_lock = threading.Lock()
        
        self.current_window_start = 0
        
        # metrics to track
        self.duplicate_chunks_received = 0
        self.duplicate_chunks_received_lock = threading.Lock()
        self.chunks_received_by_server = 0
        self.chunks_received_by_peers = 0
        
        # initialize socket
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if addr is None:
            self.sock.bind(('127.0.0.1', 0)) # 0 for ephermal port
        else: 
            self.sock.bind(addr)
        self.sock.settimeout(TIMEOUT)

        self.this_peer = PeerState(None, self.sock.getsockname())

        self.log(f'socket bound to {self.sock.getsockname()}')

    def start(self):
        # attempt to register peer with tracker
        while True:
            try:
                header = serializeHeader(MessageType.REGISTER_REQ, 0, 0)
                self.sock.sendto(header, SERVER_ADDR)
                response_data, addr = self.sock.recvfrom(MTU_LIMIT)
                if addr != SERVER_ADDR: continue
                message_type, peer_id, payload_length = deserializeHeader(response_data)
                if message_type == MessageType.REGISTER_ACK:
                    self.this_peer.id = peer_id
                    break
            except TimeoutError:
                self.log('timed out registering with tracker')
        # registered successfully
        self.sock.settimeout(None)
        
        recieve_thread = threading.Thread(target=self.receive_handler)
        recieve_thread.start()

        update_peers_worker = threading.Thread(target=self.update_peers_task)
        update_peers_worker.start()
        
        measure_rtts_worker = threading.Thread(target=self.measure_rtts_task)
        measure_rtts_worker.start()
        
        request_chunks_worker = threading.Thread(target=self.request_chunks_task)
        request_chunks_worker.start()

    def request_response_handler(self, received_data, addr):
        message_type, peer_id, payload_length = deserializeHeader(received_data[:HEADER_SIZE])
        payload_data = received_data[HEADER_SIZE:]
        
        match message_type:
            case MessageType.PEER_ID_DATA:
                if addr != SERVER_ADDR: return
                with self.online_peers_lock:
                    for peer_data in struct.iter_unpack(PEER_DATA_FORMAT, payload_data):
                        peer = deserializePeerData(peer_data)
                        if peer.id != self.this_peer.id and not peer.id in self.online_peers:
                            self.online_peers[peer.id] = PeerState(peer.id, peer.addr)
            
            case MessageType.HEARTBEAT_REQ:
                header_data = serializeHeader(MessageType.HEARTBEAT_ACK, self.this_peer.id, 0)
                self.sock.sendto(header_data, addr)
                
            case MessageType.HEARTBEAT_ACK:
                with self.online_peers_lock:
                    current_time = time.monotonic()
                    peer = self.online_peers.get(peer_id)
                    if peer is not None:
                        peer.last_rtt = current_time - peer.last_heartbeat_req_time
                        peer.last_heartbeat_answered = True
                        peer.consecutive_heartbeats_unanswered = 0
            
            case MessageType.CHUNK_BITMAP:
                with self.online_peers_lock:
                    peer = self.online_peers.get(peer_id)
                if peer is not None:
                    peer.chunk_bitmap = bytearray(struct.unpack(CHUNK_BITMAP_FORMAT, payload_data)[0])
            
            case MessageType.CHUNK_REQ:
                chunk_id: int = struct.unpack(CHUNK_REQ_FORMAT, payload_data)[0]
                chunk = self.chunks_by_id.get(chunk_id)
                if chunk is not None:
                    header_data = serializeHeader(MessageType.CHUNK_DATA, self.this_peer.id, 0)
                    chunk_hash = sha256(chunk.data).digest()
                    payload_data = struct.pack(CHUNK_DATA_FORMAT, chunk_id, chunk.data, chunk_hash)
                    data = header_data + payload_data
                    self.sock.sendto(data, addr)
                    self.log(f'sent chunk {chunk_id} to peer {peer_id}')
            
            case MessageType.CHUNK_DATA:
                chunk_id, chunk_data, chunk_hash = struct.unpack(CHUNK_DATA_FORMAT, payload_data)
                existing_chunk = self.chunks_by_id.get(int(chunk_id))
                # existing_chunk = self.chunks_by_hash.get(chunk_hash)
                if existing_chunk is not None:
                    with self.duplicate_chunks_received_lock:
                        self.duplicate_chunks_received += 1
                        return
                
                chunk = Chunk(chunk_id, chunk_data)
                self.chunks_by_hash[chunk_hash] = chunk
                self.chunks_by_id[chunk_id] = chunk
                with self.bitmap_lock:
                    self.this_peer.set_chunk_status(chunk_id, True)
                    with self.current_window_start_lock:
                        i = self.current_window_start
                        while i < CHUNK_COUNT and self.this_peer.get_chunk_status(i) == 1:
                            i += 1
                        self.current_window_start = i
                
                # updating metrics
                if peer_id == 1:
                    self.chunks_received_by_server += 1
                else:
                    self.chunks_received_by_peers += 1

    def receive_handler(self):
        while True:
            try:
                data, addr = self.sock.recvfrom(MTU_LIMIT)
                # create worker thread once data is recieved to handle it
                requestWorker = threading.Thread(target=self.request_response_handler, args=(data, addr))
                requestWorker.start()
            except TimeoutError:
                pass

    def update_peers_task(self):
        while True:
            header_data = serializeHeader(MessageType.PEER_ID_REQ, self.this_peer.id, 0)
            self.sock.sendto(header_data, SERVER_ADDR)
            self.log('requested peer list from tracker')
            
            time.sleep(UPDATE_PEERS_INTERVAL)

    def measure_rtts_task(self):
        while True:
            # send heartbeat requests to peers
            header_data = serializeHeader(MessageType.HEARTBEAT_REQ, self.this_peer.id, 0)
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
            
            # build priority queue of peers
            with self.online_peers_lock, self.peer_pq_lock:
                self.peer_pq = list(self.online_peers.values())
                heapq.heapify(self.peer_pq)
                self.log(f"Peer queue size: {len(self.peer_pq)}")
            
            self.log(f'peer priority queue: {self.peer_pq}')

    def request_chunks_task(self):
        while True:
            with self.current_window_start_lock:
                current_start = self.current_window_start
            for chunk_no in range(current_start, min(current_start + CHUNK_REQUEST_WINDOW_SIZE, CHUNK_COUNT)):
                best_peer = None
                with self.bitmap_lock:
                    if self.this_peer.get_chunk_status(chunk_no) == 1: continue
                with self.peer_pq_lock:
                    for peer in self.peer_pq:
                        if peer.get_chunk_status(chunk_no) == 1:
                            best_peer = peer
                            break
                if best_peer is not None:
                    header_data = serializeHeader(MessageType.CHUNK_REQ, self.this_peer.id, 0)
                    payload_data = struct.pack(CHUNK_REQ_FORMAT, chunk_no)
                    data = header_data + payload_data
                    self.sock.sendto(data, best_peer.addr)
                    self.log(f'requested chunk {chunk_no} from peer {best_peer.id}')
            
            time.sleep(CHUNK_REQ_INTERVAL)
            
            if bytes(self.this_peer.chunk_bitmap) == (b'\xff' * 32):
                self.this_peer.is_map_complete = True
            
            # update peers with new bitmap
            header_data = serializeHeader(MessageType.CHUNK_BITMAP, self.this_peer.id, 0)
            payload_data = bytes(self.this_peer.chunk_bitmap)
            data = header_data + payload_data
            with self.online_peers_lock:
                peers_snapshot = list(self.online_peers.values())
            for peer in peers_snapshot:
                self.sock.sendto(data, peer.addr)
        
    def log(self, text):
        if LOG: print(f'(peer {self.this_peer.id if self.this_peer.id is not None else '_'}): {text}')

if __name__ == '__main__':
    peer = Peer()
    peer.start()