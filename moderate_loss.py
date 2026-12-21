from peer import Peer
from tracker import Tracker
import time

tracker = Tracker()
tracker.start()
print('tracker started')
peers = [Peer() for i in range(4)]
for peer in peers:
    peer.start()
print('4 peers started')

start_time = time.monotonic()

while True:
    all_peers_finished = True
    for peer in peers:
        if not peer.this_peer.is_map_complete:
            all_peers_finished = False
    if all_peers_finished: break
    time.sleep(0.001)

duplicate_chunk_count = 0
for peer in peers:
    duplicate_chunk_count += peer.duplicate_chunks_received

finish_time = time.monotonic()
total_time_taken = finish_time - start_time
print(f'duplicate chunks: {duplicate_chunk_count}')
print(f'duplicate chunk percentage: {(duplicate_chunk_count/(256*4))*100}%')
exit()