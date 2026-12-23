import json
import os
import subprocess
import sys
import time
from config import CHUNK_COUNT
from tracker import Tracker

os.makedirs("results/peer_churn", exist_ok=True)
run_id = os.environ.get("RUN_ID", "1")

# Expect 3 surviving clients (Clients 1, 3, 4) to reach 100% after Client 2 is hard-killed
tracker = Tracker(expected_clients=3, stats_out=f"results/peer_churn/tracker_run{run_id}.json")
tracker.start()

procs: list[subprocess.Popen] = []
for idx in range(4):
    ip = f"127.0.0.{idx+2}"
    pkt_log = f"results/peer_churn/packets_peer{idx+1}_run{run_id}.csv"
    met_out = f"results/peer_churn/metrics_peer{idx+1}_run{run_id}.json"
    proc = subprocess.Popen(
        [
            sys.executable,
            "peer.py",
            "--ip", ip,
            "--packet-log", pkt_log,
            "--metrics-out", met_out,
            "--keep-seeding-sec", "3.0",
            "--timeout", "25.0",
        ]
    )
    procs.append(proc)

start_time = time.monotonic()
client2_killed = False
client2_pkt_log = f"results/peer_churn/packets_peer2_run{run_id}.csv"

while time.monotonic() - start_time < 25.0:
    # Monitor Client 2 RX CHUNK_DATA lines in its live log (or kill at ~50% swarm time / chunk count)
    if not client2_killed and os.path.exists(client2_pkt_log):
        try:
            with open(client2_pkt_log, "r", encoding="utf-8") as f:
                rx_chunks = sum(1 for line in f if ",RX,CHUNK_DATA," in line)
            if rx_chunks >= CHUNK_COUNT // 2:  # 128 chunks = 50% progress!
                procs[1].kill()  # HARD KILL (SIGKILL / TerminateProcess) — zero graceful cleanup!
                procs[1].wait()
                client2_killed = True
                print(f"[Peer Churn Run {run_id}] HARD KILLED Client 2 at {rx_chunks}/256 chunks ({time.monotonic() - start_time:.2f}s)!")
        except OSError:
            pass

    if client2_killed and len(tracker.completed_clients) >= 3:
        break
    time.sleep(0.02)

# Fallback if Client 2 finished so fast before log flush check caught 50%: enforce test validity
if not client2_killed:
    procs[1].kill()
    print("[Peer Churn] Warning: Client 2 killed late; reduce poll interval if needed.")

# Wait for surviving Clients 1, 3, 4 to write metrics and exit cleanly
for idx in (0, 2, 3):
    procs[idx].wait(timeout=10.0)

total_time = time.monotonic() - start_time
tracker.stop()

surviving_complete = 0
for idx in (0, 2, 3):
    m_path = f"results/peer_churn/metrics_peer{idx+1}_run{run_id}.json"
    if os.path.exists(m_path):
        with open(m_path, encoding="utf-8") as f:
            m = json.load(f)
            if m.get("is_map_complete"):
                surviving_complete += 1

print(f"[Peer Churn Run {run_id}] Surviving peers completed: {surviving_complete}/3 in {total_time:.3f}s")
assert client2_killed, "FAILED: Client 2 was not killed during run"
assert surviving_complete == 3, f"FAILED: deadlock or incomplete map ({surviving_complete}/3 finished)"
print("PASS: Peer Churn acceptance criteria met!")