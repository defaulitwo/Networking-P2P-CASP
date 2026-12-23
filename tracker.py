import argparse
import hashlib
import json
import random
import socket
import struct
import threading
import time
from config import *
from protocol import *
from serialization import *
from common import *
from peer import Peer

LOG = False

def create_deterministic_chunks() -> tuple[bytes, bytes, list[tuple[bytes, bytes]]]:
    rng = random.Random(RANDOM_SEED)
    raw_file = rng.randbytes(FILE_SIZE)
    full_hash = hashlib.sha256(raw_file).digest()
    chunks = []
    for i in range(CHUNK_COUNT):
        block = raw_file[i * CHUNK_SIZE : (i + 1) * CHUNK_SIZE]
        chunks.append((hashlib.sha256(block).digest(), block))
    return raw_file, full_hash, chunks


class Tracker:
    def __init__(self, addr=None, expected_clients: int = 4, stats_out: str | None = None) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(SERVER_ADDR if addr is None else addr)
        self.sock.settimeout(0.5)

        self.online_peers: dict[int, PeerState] = {}
        self.online_peers_lock = threading.Lock()
        self.last_peer_id = 0
        self.seq_num = 0
        self.expected_clients = expected_clients
        self.completed_clients: set[int] = set()
        self.corrupted_clients: set[int] = set()
        self.running = True
        self.stats_out = stats_out
        self.start_time = time.monotonic()
        self.seed_peer: Peer | None = None
        self.expected_file_hash = b""

    def start(self):
        _, self.expected_file_hash, chunks = create_deterministic_chunks()

        threading.Thread(target=self.receive_handler, daemon=True).start()
        threading.Thread(target=self.measure_rtts_task, daemon=True).start()

        # Start restricted initial seeder (assigned peer_id = 1) with 50 kbps hard cap
        self.seed_peer = Peer(addr=SEEDER_ADDR, is_seeder=True, throttle_bps=SERVER_THROTTLE_BPS)
        for cid, (chash, cdata) in enumerate(chunks):
            c = Chunk(cid, cdata)
            self.seed_peer.chunks_by_id[cid] = c
            self.seed_peer.chunks_by_hash[chash] = c
        self.seed_peer.this_peer.chunk_bitmap = bytearray(b"\xff" * 32)
        self.seed_peer.this_peer.is_map_complete = True
        self.seed_peer.start()

    def stop(self):
        self.running = False
        if self.seed_peer:
            self.seed_peer.stop()
        if self.stats_out:
            elapsed = max(0.001, time.monotonic() - self.start_time)
            seeder_bytes = self.seed_peer.total_bytes_sent if self.seed_peer else 0
            with open(self.stats_out, "w", encoding="utf-8") as f:
                json.dump({
                    "seeder_bytes_sent": seeder_bytes,
                    "seeder_outbound_kbps": (seeder_bytes * 8.0) / (elapsed * 1000.0),
                    "completed_clients": sorted(self.completed_clients),
                    "corrupted_clients": sorted(self.corrupted_clients),
                }, f, indent=2)
        try:
            self.sock.close()
        except OSError:
            pass

    def receive_handler(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(MTU_LIMIT)
                self.handle_packet(data, addr)
            except TimeoutError:
                continue
            except OSError:
                break

    def handle_packet(self, received_data: bytes, addr):
        if len(received_data) < HEADER_SIZE:
            return
        proto_id, ver, message_type, seq, peer_id, payload_len = deserializeHeader(received_data)
        if proto_id != PROTOCOL_ID or ver != PROTOCOL_VERSION:
            return
        payload = received_data[HEADER_SIZE : HEADER_SIZE + payload_len]

        match message_type:
            case MessageType.REGISTER_REQ:
                with self.online_peers_lock:
                    existing = next((p for p in self.online_peers.values() if p.addr == addr), None)
                    if existing:
                        assigned_id = existing.id
                    else:
                        self.last_peer_id += 1
                        assigned_id = self.last_peer_id
                        self.online_peers[assigned_id] = PeerState(assigned_id, addr)
                pkt = serializeHeader(MessageType.REGISTER_ACK, assigned_id, 0, self.seq_num)
                self.seq_num += 1
                self.sock.sendto(pkt, addr)

            case MessageType.PEER_ID_REQ:
                with self.online_peers_lock:
                    body = b"".join(serializePeerData(p) for p in self.online_peers.values())
                hdr = serializeHeader(MessageType.PEER_ID_DATA, 0, len(body), self.seq_num)
                self.seq_num += 1
                self.sock.sendto(hdr + body, addr)

            case MessageType.HEARTBEAT_ACK:
                with self.online_peers_lock:
                    peer = self.online_peers.get(peer_id)
                    if peer:
                        peer.last_rtt = time.monotonic() - peer.last_heartbeat_req_time
                        peer.last_heartbeat_answered = True
                        peer.consecutive_heartbeats_unanswered = 0

            case MessageType.MAP_COMPLETE:
                if len(payload) >= 32:
                    client_hash = struct.unpack(MAP_COMPLETE_FORMAT, payload[:32])[0]
                    with self.online_peers_lock:
                        if client_hash == self.expected_file_hash:
                            self.completed_clients.add(peer_id)
                            if peer_id in self.online_peers:
                                self.online_peers[peer_id].is_map_complete = True
                        else:
                            self.corrupted_clients.add(peer_id)

    def measure_rtts_task(self):
        while self.running:
            hdr = serializeHeader(MessageType.HEARTBEAT_REQ, 0, 0, self.seq_num)
            self.seq_num += 1
            with self.online_peers_lock:
                for peer in list(self.online_peers.values()):
                    try:
                        self.sock.sendto(hdr, peer.addr)
                    except OSError:
                        pass
                    peer.last_heartbeat_req_time = time.monotonic()
                    if not peer.last_heartbeat_answered:
                        peer.consecutive_heartbeats_unanswered += 1
                    peer.last_heartbeat_answered = False

            time.sleep(MEASURE_RTT_INTERVAL)

            with self.online_peers_lock:
                dead = [
                    pid for pid, p in self.online_peers.items()
                    if pid != 1 and p.consecutive_heartbeats_unanswered >= MAX_CONSECUTIVE_HEARTBEATS_UNANSWERED
                ]
                for pid in dead:
                    del self.online_peers[pid]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected-clients", type=int, default=4)
    parser.add_argument("--stats-out", type=str, default=None)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    tracker = Tracker(expected_clients=args.expected_clients, stats_out=args.stats_out)
    tracker.start()
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        if len(tracker.completed_clients) >= args.expected_clients:
            time.sleep(0.3)  # Brief grace period for final bitmaps/metrics
            break
        time.sleep(0.05)
    tracker.stop()