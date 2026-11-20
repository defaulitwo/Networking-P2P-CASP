class PeerState:
    def __init__(self, id, addr) -> None:
        self.id = id
        self.addr = addr
        self.last_hearbeat_req_time = 0.0
        self.last_rtt = float('inf')
        self.last_heartbeat_answered = False
        self.consecutive_heartbeats_unanswered = 0
        self.bitmap = bytes([0])
        self.is_map_complete = False
        self.chunks_sent = 0
        self.chunks_recieved = 0
        
    def __lt__(self, other):
        return self.last_rtt < other.last_rtt
    
    def __repr__(self) -> str:
        return f'({self.id}, {self.addr[0]}, {self.addr[1]}, {self.last_rtt})'