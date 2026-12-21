class PeerState:
    def __init__(self, id, addr) -> None:
        self.id = id
        self.addr = addr # tuple of ip address and port
        self.last_heartbeat_req_time = 0.0
        self.last_rtt = float('inf')
        self.last_heartbeat_answered = False
        self.consecutive_heartbeats_unanswered = 0
        self.chunk_bitmap = bytearray(32) # automatically intializes 32 bytes of all zeroes
        self.is_map_complete = False
        self.chunks_sent = 0
        self.chunks_received = 0
    
    def get_chunk_status(self, i):
        byte = i // 8
        bit = i % 8
        byte_as_int = self.chunk_bitmap[byte]
        return (byte_as_int >> bit) & 1
    
    def set_chunk_status(self, i, status: bool):
        byte = i // 8
        bit = i % 8
        if status == True:
            self.chunk_bitmap[byte] |= (1 << bit)
        elif status == False:
            self.chunk_bitmap[byte] &= ~(1 << bit)
        
    # this method is used for comparing peers and ordering them in priority queue
    def __lt__(self, other):
        return self.last_rtt < other.last_rtt
    
    def __repr__(self) -> str:
        return f'({self.id}, {self.addr[0]}, {self.addr[1]})'
    
class Chunk:
    def __init__(self, chunk_no, chunk_data):
        self.id = chunk_no
        self.data = chunk_data