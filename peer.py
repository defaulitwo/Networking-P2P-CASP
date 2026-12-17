import socket
import threading
from config import *
from serialization import *
from common import *
from custom_threads import *
import time
import heapq

class Peer:
    def __init__(self) -> None:
        # initialize peer
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('127.0.0.1', 0)) # 0 for ephermal port
        self.sock.settimeout(TIMEOUT)

        self.this_peer = PeerState(None, self.sock.getsockname())
        
        self.online_peers: dict[int, PeerState] = dict()
        # online_peers will be accessed by multiple threads, so a lock is required for mutual exclusion
        self.online_peers_lock = threading.Lock()
        self.peer_pq = []

        self.log(f'socket bound to {self.sock.getsockname()}')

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
                        peer.last_rtt = current_time - peer.last_hearbeat_req_time
                        peer.last_heartbeat_answered = True
                        peer.consecutive_heartbeats_unanswered = 0
            
            case MessageType.CHUNK_BITMAP:
                with self.online_peers_lock:
                    peer = self.online_peers.get(peer_id)
                    if peer is not None:
                        peer.chunk_bitmap = payload_data[0]
            
            case MessageType.CHUNK_REQ:
                pass
            
            case MessageType.CHUNK_DATA:
                pass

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
            self.log('requesting peer list from tracker')
            
            time.sleep(UPDATE_PEERS_INTERVAL)

    def measure_rtts_task(self):
        while True:
            # send heartbeat requests to peers
            header_data = serializeHeader(MessageType.HEARTBEAT_REQ, self.this_peer.id, 0)
            with self.online_peers_lock:
                for peer in self.online_peers.values():
                    self.sock.sendto(header_data, peer.addr)
                    peer.last_hearbeat_req_time = time.monotonic()
                    if not peer.last_heartbeat_answered:
                        peer.consecutive_heartbeats_unanswered += 1
                    peer.last_heartbeat_answered = False
                    self.log(f'sent peer {peer.id} heartbeat request')
            
            time.sleep(MEASURE_RTT_INTERVAL)
            
            # dead peer detection and removal
            unresponsive_peers = []
            with self.online_peers_lock:
                for peer_id in self.online_peers.keys():
                    if self.online_peers[peer_id].consecutive_heartbeats_unanswered >= MAX_CONSECUTIVE_HEARBEATS_UNANSWERED:
                        unresponsive_peers.append(peer_id)
                for peer_id in unresponsive_peers:
                    del self.online_peers[peer_id]
                    self.log(f'peer {peer_id} removed, {MAX_CONSECUTIVE_HEARBEATS_UNANSWERED} or more consecutive unanswered heartbeats')
            
            # build priority queue of peers
            with self.online_peers_lock:
                PEER_PQ = list(self.online_peers.values())
                
            heapq.heapify(PEER_PQ)
            
            self.log(f'peer priority queue: {PEER_PQ}')

    def request_chunks_task(self):
        while True:
            pass
        
    def log(self, text):
        print(f'(peer {self.this_peer.id if self.this_peer.id is not None else '_'}): {text}')

peer1 = Peer()