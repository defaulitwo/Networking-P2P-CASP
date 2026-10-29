from config import CHUNK_SIZE, SERVER_PORT, FILE_SIZE
import json
import hashlib
import random
import socket
import threading
import struct

random.seed(42)  # Set a seed for reproducibility

chunks: list[tuple[str, bytes]] = []

# peer_registry: dict[int, list[str]] = {}

peers_available: set[int] = set()  # Set to store available peers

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

class ServerAdministrativeThread(threading.Thread):
    def __init__(self, port, tcpClientSocket):
        super().__init__()
        self.daemon = True  # Set the thread as a daemon thread
        self.port = port
        self.tcpClientSocket = tcpClientSocket
        print("new ServerAdministrativeThread created for peer " + str(port))

    def run(self):
        while True:
            peers_available.add(self.port)
            # self.tcpClientSocket.sendall(json.dumps(chunks).encode("utf-8"))
            self.tcpClientSocket.recvfrom(1024)
        peers_available.discard(self.port)
        self.tcpClientSocket.close()
        print("ServerAdministrativeThread closed for peer " + str(self.port))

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




