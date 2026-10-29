from config import HOSTNAME, SERVER_PORT
import socket

peerTCPSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

peerTCPSocket.connect((HOSTNAME, SERVER_PORT))

while True:
    pass