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
    
finish_time = time.monotonic()
total_time_taken = finish_time - start_time
print(f'all peers finished in {total_time_taken} seconds')
exit()