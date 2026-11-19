import time

class PeerState:
    def __init__(self, peer_id, addr, bitmap) -> None:
        self.peer_id = peer_id
        self.addr = addr
        self.last_hearbeat_req_time = 0.0
        self.last_rtt = float('inf')
        # self.last_heartbeat_responded = False
        self.bitmap = bitmap
        self.is_map_complete = False
    
    def __repr__(self) -> str:
        return f'({self.peer_id}, {self.addr[0]}, {self.addr[1]}, {self.last_rtt})'