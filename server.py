from config import CHUNK_SIZE, SERVER_PORT, FILE_SIZE
import config
import json
import hashlib
import random
import socket
import threading
import struct

random.seed(42)  # Set a seed for reproducibility

chunks: list[tuple[str, bytes]] = []

# peer_registry: dict[int, list[str]] = {}

online_peers: set[int] = set()  # Set to store available peers

def create_random_binary_file(size_in_bytes) -> bytes:
    return random.randbytes(size_in_bytes)

def chunk_file(file, chunk_size) -> list[tuple[str, bytes]]:
    chunks: list[tuple[str, bytes]] = []
    for chunk_number in range(FILE_SIZE // chunk_size):
        bytechunk = file[chunk_number * chunk_size : chunk_number*chunk_size + chunk_size]
        chunk_hash = hashlib.sha256(bytechunk).hexdigest()
        chunks.append((chunk_hash, bytechunk))
        print(f"Chunk {chunk_number} created: {chunk_hash} ({len(bytechunk)} bytes)")
    return chunks

def recvall(socket, n):
    data = bytearray()
    while len(data) < n:
        packet = socket.recv(n - len(data))
        if not packet:
            raise ConnectionError('Socket connection closed prematurely')
        data.extend(packet)
    return bytes(data)

class ServerAdministrativeThread(threading.Thread):
    def __init__(self, clientPort, tcpClientSocket : socket.socket):
        super().__init__()
        self.daemon = True  # Set the thread as a daemon thread
        self.clientPort = clientPort
        self.tcpClientSocket = tcpClientSocket
        print("new ServerAdministrativeThread created for peer " + str(clientPort))

    def run(self):
        try:
            while True:
                online_peers.add(self.clientPort)
                data = recvall(self.tcpClientSocket, struct.calcsize(config.TCP_Message.HEADER_FORMAT))
                message_type, payload_length = struct.unpack(config.TCP_Message.HEADER_FORMAT, data)
                if payload_length != 0:
                    payload = recvall(self.tcpClientSocket, payload_length)
                match message_type:
                    case config.TCP_Message.FILE_METADATA_REQ:
                        print("Peer " + str(self.clientPort) + " requested file metadata")
                        self.tcpClientSocket.sendall(
                            struct.pack(config.TCP_Message.HEADER_FORMAT + config.TCP_Message.FILE_METADATA_FORMAT,
                            config.TCP_Message.FILE_METADATA, 
                            struct.calcsize(config.TCP_Message.FILE_METADATA))
                        )
        finally:
            print("ServerAdministrativeThread closed for peer " + str(self.clientPort))
            online_peers.discard(self.clientPort)
            self.tcpClientSocket.close()

def main():
    global chunks
    
    file = create_random_binary_file(FILE_SIZE)  # Generates a file with the specified file size
    chunks = chunk_file(file, CHUNK_SIZE)  # Chunks the file into specified chunk size
    
    tcpServerSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcpServerSocket.bind(('localhost', SERVER_PORT))
    tcpServerSocket.listen(5)  # Listen for incoming connections
    
    while tcpServerSocket:
        print("Server is listening for incoming connections...")
        tcpClientSocket, addr = tcpServerSocket.accept()
        print(f"Accepted connection from {addr[1]}")
        port = addr[1]
        server_thread = ServerAdministrativeThread(port, tcpClientSocket)
        server_thread.start()
        
    tcpServerSocket.close()

if __name__ == "__main__":
    main()
