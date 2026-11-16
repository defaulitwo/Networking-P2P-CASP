class Peer:
    def __init__(self, peer_id, ip_address, port_number) -> None:
        self.peer_id = peer_id
        self.ip_address = ip_address
        self.port_number = port_number
        self.last_ttl = 0
        self.is_map_complete = False
    
    def __repr__(self) -> str:
        return f'({self.peer_id}, {self.ip_address}, {self.port_number})'