import json
import os
import time
from peer import Peer
from tracker import Tracker

os.makedirs("results/baseline", exist_ok=True)
run_id = os.environ.get("RUN_ID", "1")

tracker = Tracker(expected_clients=4, stats_out=f"results/baseline/tracker_run{run_id}.json")
tracker.start()

peers = [
    Peer(
        addr=(f"127.0.0.{i+2}", 0),
        packet_log_path=f"results/baseline/packets_peer{i+1}_run{run_id}.csv",
        metrics_out_path=f"results/baseline/metrics_peer{i+1}_run{run_id}.json",
    )
    for i in range(4)
]

start_time = time.monotonic()
for peer in peers:
    peer.start()

while time.monotonic() - start_time < 15.0:
    if all(p.this_peer.is_map_complete for p in peers) and len(tracker.completed_clients) == 4:
        break
    time.sleep(0.01)

total_time = time.monotonic() - start_time
for peer in peers:
    peer.stop()
tracker.stop()

with open(f"results/baseline/tracker_run{run_id}.json", encoding="utf-8") as f:
    t_stats = json.load(f)

print(f"[Baseline Run {run_id}] Total completion time: {total_time:.3f}s (Target: < 5.0s)")
print(f"[Baseline Run {run_id}] Server outbound rate:  {t_stats['seeder_outbound_kbps']:.2f} kbps (Target: <= 50.0 kbps)")
print(f"[Baseline Run {run_id}] Validated clients:     {len(t_stats['completed_clients'])}/4, Corrupted: {len(t_stats['corrupted_clients'])}")
assert total_time < 5.0, f"FAILED: completion took {total_time:.3f}s >= 5.0s"
assert t_stats["seeder_outbound_kbps"] <= 50.0, f"FAILED: server exceeded 50 kbps ({t_stats['seeder_outbound_kbps']:.2f})"
assert len(t_stats["corrupted_clients"]) == 0, "FAILED: corrupted map detected"
print("PASS: Baseline (LAN) acceptance criteria met!")