import struct
import enum

SERVER_ADDR = ("127.0.0.1", 1104)
MTU_LIMIT = 1200
TIMEOUT = 1
CHUNK_SIZE = 1024  # size of each chunk in bytes
CHUNK_COUNT = 256
FILE_SIZE = CHUNK_SIZE * CHUNK_COUNT  # size of the file in bytes (1 MB)
TTL_MAX_WAIT = 0.5
UPDATE_PEERS_INTERVAL = 30
MEASURE_RTT_INTERVAL = 3