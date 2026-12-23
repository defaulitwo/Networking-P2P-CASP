import argparse
from hashlib import sha256
import json
import socket
import struct
import threading
import time
from config import *
from protocol import *
from serialization import *
from common import *

LOG = False


class Peer:
    def __init__(
        self,
        addr=None,
        is_seeder: bool = False,
        throttle_bps: int | None = None,
        packet_log_path: str | None = None,
        metrics_out_path: str | None = None,
    ) -> None:
        self.is_seeder = is_seeder
        self.throttle_bps = throttle_bps
        self.next_allowed_send = 0.0
        self.throttle_lock = threading.Lock()

        self.online_peers: dict[int, PeerState] = {}
        self.online_peers_lock = threading.Lock()

        self.chunks_by_id: dict[int, Chunk] = {}
        self.chunks_by_hash: dict[bytes, Chunk] = {}
        self.peer_pq: list[PeerState] = []
        self.peer_pq_lock = threading.Lock()
        self.bitmap_lock = threading.Lock()

        # In-flight chunk tracker for 500 ms TTL: chunk_id -> (sent_monotonic, target_peer_id)
        self.in_flight: dict[int, tuple[float, int]] = {}
        self.in_flight_lock = threading.Lock()

        # Metrics & logging
        self.init_time = 0.0
        self.completion_time_ms = 0.0
        self.duplicate_chunks_received = 0
        self.corrupted_chunks_dropped = 0
        self.chunks_received_by_server = 0
        self.chunks_received_by_peers = 0
        self.chunks_sent_to_peers = 0
        self.signaling_bytes = 0
        self.chunk_payload_bytes = 0
        self.total_bytes_sent = 0
        self.seq_num = 0
        self.metrics_lock = threading.Lock()

        self.packet_log_path = packet_log_path
        self.metrics_out_path = metrics_out_path
        self._pkt_log_file = open(packet_log_path, "w", encoding="utf-8") if packet_log_path else None
        if self._pkt_log_file:
            self._pkt_log_file.write("timestamp_ms,direction,msg_type,seq_num,peer_id,remote_addr,bytes\n")

        self.running = True
        self.map_complete_notified = False

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0) if addr is None else addr)
        self.sock.settimeout(TIMEOUT)
        self.this_peer = PeerState(None, self.sock.getsockname())

    def _next_seq(self) -> int:
        with self.metrics_lock:
            self.seq_num += 1
            return self.seq_num

    def _record_packet(self, direction: str, msg_type: int, seq: int, pid: int, addr, nbytes: int, payload_len: int):
        with self.metrics_lock:
            if direction == "TX":
                self.total_bytes_sent += nbytes
            if msg_type == MessageType.CHUNK_DATA:
                self.chunk_payload_bytes += CHUNK_SIZE
            else:
                self.signaling_bytes += nbytes
            if self._pkt_log_file and not self._pkt_log_file.closed:
                ts = time.time() * 1000.0
                self._pkt_log_file.write(
                    f"{ts:.3f},{direction},{MessageType(msg_type).name},{seq},{pid},{addr[0]}:{addr[1]},{nbytes}\n"
                )

    def _send(self, msg_type: MessageType, payload: bytes, dest_addr) -> int:
        seq = self._next_seq()
        pid = self.this_peer.id if self.this_peer.id is not None else 0
        pkt = serializeHeader(msg_type, pid, len(payload), seq) + payload

        # Enforce server hard bandwidth limit (<= 50 kbps) on ALL seeder outbound packets
        if self.throttle_bps:
            with self.throttle_lock:
                now = time.monotonic()
                if self.next_allowed_send > now:
                    time.sleep(self.next_allowed_send - now)
                now = time.monotonic()
                tx_time = (len(pkt) * 8.0) / float(self.throttle_bps)
                self.next_allowed_send = max(now, self.next_allowed_send) + tx_time

        try:
            self.sock.sendto(pkt, dest_addr)
            self._record_packet("TX", int(msg_type), seq, pid, dest_addr, len(pkt), len(payload))
        except OSError:
            pass
        return seq

    def start(self):
        self.init_time = time.monotonic()
        while self.running:
            try:
                self._send(MessageType.REGISTER_REQ, b"", SERVER_ADDR)
                response_data, addr = self.sock.recvfrom(MTU_LIMIT)
                if addr != SERVER_ADDR or len(response_data) < HEADER_SIZE:
                    continue
                proto_id, ver, msg_type, seq, peer_id, plen = deserializeHeader(response_data)
                if proto_id == PROTOCOL_ID and msg_type == MessageType.REGISTER_ACK:
                    self.this_peer.id = peer_id
                    self._record_packet("RX", msg_type, seq, peer_id, addr, len(response_data), plen)
                    break
            except TimeoutError:
                pass

        self.sock.settimeout(0.3)
        threading.Thread(target=self.receive_handler, daemon=True).start()
        if not self.is_seeder:
            threading.Thread(target=self.update_peers_task, daemon=True).start()
            threading.Thread(target=self.measure_rtts_task, daemon=True).start()
            threading.Thread(target=self.request_chunks_task, daemon=True).start()
            threading.Thread(target=self.broadcast_bitmap_task, daemon=True).start()

    def stop(self):
        self.running = False
        if self.metrics_out_path and not self.is_seeder:
            with open(self.metrics_out_path, "w", encoding="utf-8") as f:
                json.dump(self.get_metrics(), f, indent=2)
        with self.metrics_lock:
            if self._pkt_log_file and not self._pkt_log_file.closed:
                try:
                    self._pkt_log_file.flush()
                    self._pkt_log_file.close()
                except OSError:
                    pass
        try:
            self.sock.close()
        except OSError:
            pass

    def get_metrics(self) -> dict:
        total_rx = self.chunks_received_by_peers + self.chunks_received_by_server
        p2p_ratio = (self.chunks_received_by_peers / total_rx) if total_rx > 0 else 0.0
        overhead_ratio = (self.signaling_bytes / self.chunk_payload_bytes) if self.chunk_payload_bytes > 0 else 0.0
        with self.online_peers_lock:
            rtt_map = {
                str(pid): round(p.mean_rtt_ms, 3)
                for pid, p in self.online_peers.items()
                if p.mean_rtt_ms >= 0
            }
        return {
            "peer_id": self.this_peer.id,
            "is_map_complete": self.this_peer.is_map_complete,
            "chunks_owned": len(self.chunks_by_id),
            "completion_time_ms": round(self.completion_time_ms, 2),
            "p2p_transfer_ratio": round(p2p_ratio, 4),
            "chunks_from_peers": self.chunks_received_by_peers,
            "chunks_from_server": self.chunks_received_by_server,
            "chunks_sent_to_peers": self.chunks_sent_to_peers,
            "duplicate_chunk_count": self.duplicate_chunks_received,
            "corrupted_chunks_dropped": self.corrupted_chunks_dropped,
            "signaling_overhead": round(overhead_ratio, 4),
            "signaling_bytes": self.signaling_bytes,
            "chunk_payload_bytes": self.chunk_payload_bytes,
            "mean_rtt_per_peer": rtt_map,
        }

    def receive_handler(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(MTU_LIMIT)
                threading.Thread(target=self.request_response_handler, args=(data, addr), daemon=True).start()
            except TimeoutError:
                continue
            except OSError:
                break

    def request_response_handler(self, received_data: bytes, addr):
        if len(received_data) < HEADER_SIZE:
            return
        proto_id, ver, message_type, seq, peer_id, payload_len = deserializeHeader(received_data)
        if proto_id != PROTOCOL_ID or ver != PROTOCOL_VERSION:
            return
        payload_data = received_data[HEADER_SIZE : HEADER_SIZE + payload_len]
        self._record_packet("RX", message_type, seq, peer_id, addr, len(received_data), payload_len)

        match message_type:
            case MessageType.PEER_ID_DATA:
                if addr != SERVER_ADDR:
                    return
                with self.online_peers_lock:
                    for peer_tuple in struct.iter_unpack(PEER_DATA_FORMAT, payload_data):
                        peer = deserializePeerData(peer_tuple)
                        if peer.id != self.this_peer.id and peer.id not in self.online_peers:
                            if peer.id == 1:
                                peer.chunk_bitmap = bytearray(b"\xff" * 32)
                            self.online_peers[peer.id] = peer

            case MessageType.HEARTBEAT_REQ:
                # Echo back the exact seq_num so requester matches RTT sample cleanly
                pid = self.this_peer.id if self.this_peer.id is not None else 0
                pkt = serializeHeader(MessageType.HEARTBEAT_ACK, pid, 0, seq)
                try:
                    self.sock.sendto(pkt, addr)
                    self._record_packet("TX", int(MessageType.HEARTBEAT_ACK), seq, pid, addr, len(pkt), 0)
                except OSError:
                    pass

            case MessageType.HEARTBEAT_ACK:
                now = time.monotonic()
                with self.online_peers_lock:
                    peer = self.online_peers.get(peer_id)
                    if peer is not None:
                        t0 = peer.pending_hb_times.pop(seq, peer.last_heartbeat_req_time)
                        if t0 > 0:
                            sample = max(0.00005, now - t0)
                            # EWMA smoothed RTT
                            peer.last_rtt = sample if peer.last_rtt == float('inf') else (0.7 * peer.last_rtt + 0.3 * sample)
                            peer.rtt_samples.append(sample)
                        peer.hb_acked += 1
                        peer.last_heartbeat_answered = True
                        peer.consecutive_heartbeats_unanswered = 0

            case MessageType.CHUNK_BITMAP:
                if len(payload_data) >= 32:
                    with self.online_peers_lock:
                        peer = self.online_peers.get(peer_id)
                        if peer is not None:
                            peer.chunk_bitmap = bytearray(struct.unpack(CHUNK_BITMAP_FORMAT, payload_data[:32])[0])

            case MessageType.CHUNK_REQ:
                if len(payload_data) < 1:
                    return
                chunk_id = struct.unpack(CHUNK_REQ_FORMAT, payload_data[:1])[0]
                chunk = self.chunks_by_id.get(chunk_id)
                if chunk is not None:
                    chunk_hash = sha256(chunk.data).digest()
                    out_payload = struct.pack(CHUNK_DATA_FORMAT, chunk_id, chunk.data, chunk_hash)
                    self._send(MessageType.CHUNK_DATA, out_payload, addr)
                    with self.metrics_lock:
                        self.chunks_sent_to_peers += 1

            case MessageType.CHUNK_DATA:
                expected_len = struct.calcsize(CHUNK_DATA_FORMAT)
                if len(payload_data) < expected_len:
                    return
                chunk_id, chunk_data, chunk_hash = struct.unpack(CHUNK_DATA_FORMAT, payload_data[:expected_len])

                # Content-addressable SHA-256 verification (detect & drop corrupted chunks)
                if sha256(chunk_data).digest() != chunk_hash:
                    with self.metrics_lock:
                        self.corrupted_chunks_dropped += 1
                    return

                with self.in_flight_lock:
                    self.in_flight.pop(chunk_id, None)

                with self.bitmap_lock:
                    if chunk_id in self.chunks_by_id:
                        with self.metrics_lock:
                            self.duplicate_chunks_received += 1
                        return
                    chunk = Chunk(chunk_id, chunk_data)
                    self.chunks_by_id[chunk_id] = chunk
                    self.chunks_by_hash[chunk_hash] = chunk
                    self.this_peer.set_chunk_status(chunk_id, True)
                    done = len(self.chunks_by_id) == CHUNK_COUNT

                with self.metrics_lock:
                    if peer_id == 1:
                        self.chunks_received_by_server += 1
                    else:
                        self.chunks_received_by_peers += 1

                if done and not self.this_peer.is_map_complete:
                    self.this_peer.is_map_complete = True
                    self.completion_time_ms = (time.monotonic() - self.init_time) * 1000.0
                    self._notify_map_complete()

    def _notify_map_complete(self):
        if self.map_complete_notified:
            return
        self.map_complete_notified = True
        assembled = b"".join(self.chunks_by_id[i].data for i in range(CHUNK_COUNT))
        digest = sha256(assembled).digest()
        payload = struct.pack(MAP_COMPLETE_FORMAT, digest)
        self._broadcast_bitmap()
        # Send 3 times spaced 80 ms apart so packet loss on MAP_COMPLETE doesn't stall validation
        for _ in range(3):
            if not self.running:
                break
            self._send(MessageType.MAP_COMPLETE, payload, SERVER_ADDR)
            time.sleep(0.08)

    def _broadcast_bitmap(self):
        with self.bitmap_lock:
            bmap = bytes(self.this_peer.chunk_bitmap)
        with self.online_peers_lock:
            targets = [p.addr for pid, p in self.online_peers.items() if pid != 1]
        for t_addr in targets:
            self._send(MessageType.CHUNK_BITMAP, bmap, t_addr)

    def broadcast_bitmap_task(self):
        while self.running:
            self._broadcast_bitmap()
            time.sleep(BITMAP_BROADCAST_INTERVAL)

    def update_peers_task(self):
        while self.running:
            self._send(MessageType.PEER_ID_REQ, b"", SERVER_ADDR)
            time.sleep(UPDATE_PEERS_INTERVAL)

    def measure_rtts_task(self):
        while self.running:
            with self.online_peers_lock:
                peers_list = list(self.online_peers.values())
            for peer in peers_list:
                now = time.monotonic()
                if not peer.last_heartbeat_answered:
                    peer.consecutive_heartbeats_unanswered += 1
                peer.last_heartbeat_answered = False
                peer.last_heartbeat_req_time = now
                peer.hb_sent += 1
                seq = self._send(MessageType.HEARTBEAT_REQ, b"", peer.addr)
                peer.pending_hb_times[seq] = now

            time.sleep(MEASURE_RTT_INTERVAL)

            # Evict dead peers (Peer Churn handling) and sort priority list by true ascending RTT/loss score
            with self.online_peers_lock:
                dead_ids = [
                    pid for pid, p in self.online_peers.items()
                    if pid != 1 and p.consecutive_heartbeats_unanswered >= MAX_CONSECUTIVE_HEARTBEATS_UNANSWERED
                ]
                for pid in dead_ids:
                    del self.online_peers[pid]
                sorted_peers = sorted(self.online_peers.values())

            if dead_ids:
                with self.in_flight_lock:
                    for cid in [c for c, (_, pid) in self.in_flight.items() if pid in dead_ids]:
                        del self.in_flight[cid]

            with self.peer_pq_lock:
                self.peer_pq = sorted_peers

    def request_chunks_task(self):
        # Stagger starting offset per peer so 4 clients pull disjoint chunks from the 50 kbps seeder!
        offset = ((max(2, self.this_peer.id or 2) - 2) * (CHUNK_COUNT // 4)) % CHUNK_COUNT

        while self.running and not self.this_peer.is_map_complete:
            now = time.monotonic()
            expired_targets: set[tuple[int, int]] = set()

            # 1. Check 500 ms TTL timeouts on in-flight chunk requests
            with self.in_flight_lock:
                for cid, (t_sent, target_pid) in list(self.in_flight.items()):
                    if now - t_sent >= TTL_MAX_WAIT:
                        expired_targets.add((cid, target_pid))
                        del self.in_flight[cid]

            if expired_targets:
                with self.online_peers_lock:
                    for _, bad_pid in expired_targets:
                        if bad_pid in self.online_peers and bad_pid != 1:
                            self.online_peers[bad_pid].timeouts += 1

            # 2. Fill request window up to CHUNK_REQUEST_WINDOW_SIZE
            with self.in_flight_lock:
                slots = CHUNK_REQUEST_WINDOW_SIZE - len(self.in_flight)
                active_ids = set(self.in_flight.keys())

            if slots > 0:
                with self.peer_pq_lock:
                    ranked_peers = list(self.peer_pq)
                if not ranked_peers:
                    with self.online_peers_lock:
                        ranked_peers = sorted(self.online_peers.values())

                # Pass 1: Prefer chunks already available on P2P peers (fast LAN) over throttled seeder
                candidates: list[tuple[int, PeerState]] = []
                seeder_fallbacks: list[tuple[int, PeerState]] = []

                for step in range(CHUNK_COUNT):
                    cid = (offset + step) % CHUNK_COUNT
                    if cid in active_ids:
                        continue
                    with self.bitmap_lock:
                        if self.this_peer.get_chunk_status(cid) == 1:
                            continue

                    avoid_pid = next((pid for c, pid in expired_targets if c == cid), None)
                    chosen = None
                    fallback = None
                    for peer in ranked_peers:
                        if peer.get_chunk_status(cid) == 1:
                            if peer.id == avoid_pid and len(ranked_peers) > 1:
                                fallback = peer
                                continue
                            chosen = peer
                            break
                    chosen = chosen or fallback
                    if chosen is not None:
                        if chosen.id != 1:
                            candidates.append((cid, chosen))
                        else:
                            seeder_fallbacks.append((cid, chosen))
                        if len(candidates) >= slots:
                            break

                # Only pull 1 chunk at a time from the 50 kbps seeder so we don't overflow its 500ms queue!
                seeder_in_flight = sum(1 for _, (_, pid) in self.in_flight.items() if pid == 1)
                selected = candidates[:slots]
                if len(selected) < slots and seeder_fallbacks and seeder_in_flight < 2:
                    selected.append(seeder_fallbacks[0])

                for cid, target_peer in selected:
                    self._send(MessageType.CHUNK_REQ, struct.pack(CHUNK_REQ_FORMAT, cid), target_peer.addr)
                    with self.in_flight_lock:
                        self.in_flight[cid] = (time.monotonic(), target_peer.id)

            time.sleep(CHUNK_REQ_INTERVAL)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ip", type=str, default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--packet-log", type=str, default=None)
    parser.add_argument("--metrics-out", type=str, default=None)
    parser.add_argument("--keep-seeding-sec", type=float, default=2.5)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    p = Peer(
        addr=(args.ip, args.port),
        packet_log_path=args.packet_log,
        metrics_out_path=args.metrics_out,
    )
    p.start()
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        if p.this_peer.is_map_complete:
            # Stay alive briefly to finish seeding lagging peers before exiting
            time.sleep(args.keep_seeding_sec)
            break
        time.sleep(0.05)
    p.stop()