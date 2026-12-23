class PeerState:
    def __init__(self, id, addr) -> None:
        self.id = id
        self.addr = addr
        self.last_heartbeat_req_time = 0.0
        self.pending_hb_times: dict[int, float] = {}
        self.last_rtt = float('inf')
        self.rtt_samples: list[float] = []
        self.hb_sent = 0
        self.hb_acked = 0
        self.timeouts = 0
        self.last_heartbeat_answered = True
        self.consecutive_heartbeats_unanswered = 0
        self.chunk_bitmap = bytearray(32)
        self.is_map_complete = False
        self.chunks_sent = 0
        self.chunks_received = 0

    def get_chunk_status(self, i: int) -> int:
        return (self.chunk_bitmap[i // 8] >> (i % 8)) & 1

    def set_chunk_status(self, i: int, status: bool) -> None:
        if status:
            self.chunk_bitmap[i // 8] |= (1 << (i % 8))
        else:
            self.chunk_bitmap[i // 8] &= ~(1 << (i % 8))

    @property
    def mean_rtt_ms(self) -> float:
        if not self.rtt_samples:
            return -1.0
        return (sum(self.rtt_samples) / len(self.rtt_samples)) * 1000.0

    @property
    def routing_score(self) -> float:
        # Deprioritize the throttled central seeder (id == 1) whenever real peers exist
        if self.id == 1:
            return 1e9
        base_rtt = self.last_rtt if self.last_rtt != float('inf') else 0.5
        loss_rate = 0.0
        if self.hb_sent >= 2:
            loss_rate = max(0.0, 1.0 - (self.hb_acked / self.hb_sent))
        return base_rtt * (1.0 + 3.0 * loss_rate) + (0.15 * self.timeouts)

    def __lt__(self, other):
        return self.routing_score < other.routing_score

    def __repr__(self) -> str:
        return f'({self.id}, {self.addr[0]}, {self.addr[1]})'


class Chunk:
    def __init__(self, chunk_no: int, chunk_data: bytes):
        self.id = chunk_no
        self.data = chunk_data