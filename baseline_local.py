import socket
import struct
import subprocess
import time
from common import *
from config import *
from serialization import *

print("Starting tracker")
trackerProcess = subprocess.Popen(
    ["python3", "tracker.py"], 
    stdout=subprocess.PIPE, 
    stderr=subprocess.PIPE, 
    text=True
)
print("Tracker started")

time.sleep(0.5)

print("Starting 4 peers")
peer_processes = []
for i in range(4):
    peer_processes.append(
        subprocess.Popen(
            ["python3", "./peer.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    )

time.sleep(1.0)

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("localhost", 0))
s.settimeout(2.0)

ONLINE_PEERS = []

def getPeers():
    data = serializeHeader(MessageType.PEER_ID_REQ, 0, 0)
    s.sendto(data, SERVER_ADDR)
    try:
        response_data, _ = s.recvfrom(MTU_LIMIT)
        message_type, peer_id, payload_length = deserializeHeader(response_data)
        if message_type == MessageType.PEER_ID_DATA:
            for peer_data in struct.iter_unpack(PEER_DATA_FORMAT, response_data[HEADER_SIZE:]):
                ONLINE_PEERS.append(deserializePeerData(peer_data))
        print("Online peers:", ONLINE_PEERS)
    except socket.timeout:
        print("Timed out waiting for tracker response.")

try:
    getPeers()
finally:
    trackerProcess.terminate()
    for process in peer_processes:
        process.terminate()
    s.close()