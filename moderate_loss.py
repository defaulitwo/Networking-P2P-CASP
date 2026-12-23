import json
import os
import time
from config import CHUNK_COUNT
from peer import Peer
from tracker import Tracker

os.makedirs("results/moderate_loss", exist_ok=True)
run_id = os.environ.get("RUN_ID", "1")

tracker = Tracker(expected_clients=4, stats_out=f"results/moderate_loss/tracker_run{run_id}.json")
tracker.start()

peers = [
    Peer(
        addr=(f"127.0.0.{i+2}", 0),
        packet_log_path=f"results/moderate_loss/packets_peer{i+1}_run{run_id}.csv",
        metrics_out_path=f"results/moderate_loss/metrics_peer{i+1}_run{run_id}.json",
    )
    for i in range(4)
]

start_time = time.monotonic()
for peer in peers:
    peer.start()

while time.monotonic() - start_time < 25.0:
    if all(p.this_peer.is_map_complete for p in peers) and len(tracker.completed_clients) == 4:
        break
    time.sleep(0.01)

total_time = time.monotonic() - start_time
total_dups = sum(p.duplicate_chunks_received for p in peers)
dup_pct = (total_dups / (CHUNK_COUNT * 4)) * 100.0

for peer in peers:
    peer.stop()
tracker.stop()

with open(f"results/moderate_loss/tracker_run{run_id}.json", encoding="utf-8") as f:
    t_stats = json.load(f)

print(f"[Moderate Loss Run {run_id}] Total completion time: {total_time:.3f}s")
print(f"[Moderate Loss Run {run_id}] Duplicate chunks:      {total_dups}/{CHUNK_COUNT*4} ({dup_pct:.2f}%, Target: <= 2.0%)")
print(f"[Moderate Loss Run {run_id}] Validated clients:     {len(t_stats['completed_clients'])}/4, Corrupted: {len(t_stats['corrupted_clients'])}")
assert len(t_stats["completed_clients"]) == 4 and len(t_stats["corrupted_clients"]) == 0, "FAILED: incomplete or corrupted map"
assert dup_pct <= 2.0, f"FAILED: duplicate rate {dup_pct:.2f}% > 2.0%"
print("PASS: Moderate Loss (5%) acceptance criteria met!")