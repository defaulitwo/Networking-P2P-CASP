import os
import time
from peer import Peer
from tracker import Tracker

os.makedirs("results/asymmetric_delay", exist_ok=True)
run_id = os.environ.get("RUN_ID", "1")

tracker = Tracker(expected_clients=4, stats_out=f"results/asymmetric_delay/tracker_run{run_id}.json")
tracker.start()

# Clients 1 & 2 (127.0.0.2, 127.0.0.3) -> Impaired by tc netem (delay 100ms 20ms)
# Clients 3 & 4 (127.0.0.4, 127.0.0.5) -> Unimpaired fast LAN peers
client_ips = ["127.0.0.2", "127.0.0.3", "127.0.0.4", "127.0.0.5"]
peers = [
    Peer(
        addr=(ip, 5001 + idx),
        packet_log_path=f"results/asymmetric_delay/packets_peer{idx+1}_run{run_id}.csv",
        metrics_out_path=f"results/asymmetric_delay/metrics_peer{idx+1}_run{run_id}.json",
    )
    for idx, ip in enumerate(client_ips)
]

start_time = time.monotonic()
for peer in peers:
    peer.start()

while time.monotonic() - start_time < 25.0:
    if all(p.this_peer.is_map_complete for p in peers) and len(tracker.completed_clients) == 4:
        break
    time.sleep(0.01)

total_time = time.monotonic() - start_time

impaired_sent = peers[0].chunks_sent_to_peers + peers[1].chunks_sent_to_peers
unimpaired_sent = peers[2].chunks_sent_to_peers + peers[3].chunks_sent_to_peers
total_p2p_sent = impaired_sent + unimpaired_sent
unimpaired_share_pct = (unimpaired_sent / total_p2p_sent * 100.0) if total_p2p_sent > 0 else 0.0

for peer in peers:
    peer.stop()
tracker.stop()

print(f"[Asymmetric Delay Run {run_id}] Completion time:          {total_time:.3f}s")
print(f"[Asymmetric Delay Run {run_id}] Impaired (C1+C2) served:   {impaired_sent} chunks")
print(f"[Asymmetric Delay Run {run_id}] Unimpaired (C3+C4) served: {unimpaired_sent} chunks ({unimpaired_share_pct:.2f}%, Target: > 75.0%)")
assert all(p.this_peer.is_map_complete for p in peers), "FAILED: not all peers finished"
assert unimpaired_share_pct > 75.0, f"FAILED: unimpaired P2P share {unimpaired_share_pct:.2f}% <= 75.0%"
print("PASS: Asymmetric Delay acceptance criteria met!")