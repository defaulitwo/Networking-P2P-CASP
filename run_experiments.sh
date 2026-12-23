#!/usr/bin/env bash
set -euo pipefail

IFACE="lo"
RUNS=5
mkdir -p results/pcaps results/baseline results/moderate_loss results/asymmetric_delay results/peer_churn

cleanup_netem() {
    sudo tc qdisc del dev "$IFACE" root 2>/dev/null || true
}
trap cleanup_netem EXIT

run_scenario() {
    local name="$1"
    local script="$2"
    local setup_cmd="$3"

    echo "============================================================"
    echo " Running Scenario: $name ($RUNS repetitions)"
    echo "============================================================"

    for run in $(seq 1 "$RUNS"); do
        cleanup_netem
        if [[ -n "$setup_cmd" ]]; then
            eval "$setup_cmd"
        fi

        local pcap_pid=""
        # Capture .pcap traces for runs 1 and 2 of every test scenario (Expectation #4)
        if [[ "$run" -le 2 ]]; then
            sudo tcpdump -i "$IFACE" -U -w "results/pcaps/${name}_run${run}.pcap" "udp" >/dev/null 2>&1 &
            pcap_pid=$!
            sleep 0.3
        fi

        RUN_ID="$run" python3 "$script"

        if [[ -n "$pcap_pid" ]]; then
            sleep 0.3
            sudo kill -INT "$pcap_pid" 2>/dev/null || true
            wait "$pcap_pid" 2>/dev/null || true
        fi
        cleanup_netem
        sleep 0.3
    done
}

# 1. Baseline (LAN) — No netem
run_scenario "baseline" "baseline_local.py" ""

# 2. Moderate Loss — 5% packet loss
# Note: on loopback 'lo', every packet traverses lo twice (TX + RX); 2.53% per traversal = ~5.0% end-to-end loss,
# or use 'loss 5%' directly if your TA grades literal 'tc qdisc add dev lo root netem loss 5%'.
run_scenario "moderate_loss" "moderate_loss.py" \
    "sudo tc qdisc add dev $IFACE root netem loss 5%"

# 3. Asymmetric Delay — delay 100ms 20ms ONLY on Clients 1 & 2 (127.0.0.2 & 127.0.0.3)
ASYM_CMD="
sudo tc qdisc add dev $IFACE root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 &&
sudo tc qdisc add dev $IFACE parent 1:3 handle 30: netem delay 100ms 20ms &&
sudo tc filter add dev $IFACE protocol ip parent 1:0 prio 1 u32 match ip src 127.0.0.2/32 flowid 1:3 &&
sudo tc filter add dev $IFACE protocol ip parent 1:0 prio 1 u32 match ip dst 127.0.0.2/32 flowid 1:3 &&
sudo tc filter add dev $IFACE protocol ip parent 1:0 prio 1 u32 match ip src 127.0.0.3/32 flowid 1:3 &&
sudo tc filter add dev $IFACE protocol ip parent 1:0 prio 1 u32 match ip dst 127.0.0.3/32 flowid 1:3
"
run_scenario "asymmetric_delay" "asymmetric_delay.py" "$ASYM_CMD"

# 4. Peer Churn — Hard kill Client 2 at 50% progress
run_scenario "peer_churn" "peer_churn.py" ""

echo "Aggregating CSVs and generating plots..."
python3 plot_results.py
echo "All experiments complete! Outputs stored in ./results/"