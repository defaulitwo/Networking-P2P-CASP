import csv
import glob
import json
import os
import statistics
import matplotlib.pyplot as plt

SCENARIOS = ["baseline", "moderate_loss", "asymmetric_delay", "peer_churn"]
METRICS = ["completion_time_ms", "p2p_transfer_ratio", "duplicate_chunk_count", "signaling_overhead"]

rows = []
for sc in SCENARIOS:
    for path in sorted(glob.glob(f"results/{sc}/metrics_peer*_run*.json")):
        fname = os.path.basename(path)
        run_num = int(fname.split("_run")[1].split(".")[0])
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if not data.get("is_map_complete"):
            continue
        mean_rtts = list(data.get("mean_rtt_per_peer", {}).values())
        avg_rtt = round(sum(mean_rtts) / len(mean_rtts), 3) if mean_rtts else 0.0
        rows.append({
            "scenario": sc,
            "run": run_num,
            "peer_id": data["peer_id"],
            "completion_time_ms": data["completion_time_ms"],
            "p2p_transfer_ratio": data["p2p_transfer_ratio"],
            "duplicate_chunk_count": data["duplicate_chunk_count"],
            "signaling_overhead": data["signaling_overhead"],
            "mean_rtt_ms": avg_rtt,
            "chunks_sent_to_peers": data["chunks_sent_to_peers"],
        })

os.makedirs("results", exist_ok=True)
with open("results/all_runs_metrics.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)

# Compute Min / Median / Max per scenario across runs
summary_rows = []
plot_data = {m: {"median": [], "min": [], "max": []} for m in METRICS}

for sc in SCENARIOS:
    sc_rows = [r for r in rows if r["scenario"] == sc]
    for m in METRICS:
        # Per-run worst-case completion time (last client to finish) or mean across peers
        by_run = {}
        for r in sc_rows:
            by_run.setdefault(r["run"], []).append(r[m])
        if m == "completion_time_ms":
            run_vals = [max(v) for v in by_run.values()]
        elif m == "duplicate_chunk_count":
            run_vals = [sum(v) for v in by_run.values()]
        else:
            run_vals = [sum(v) / len(v) for v in by_run.values()]

        mn, med, mx = min(run_vals), statistics.median(run_vals), max(run_vals)
        summary_rows.append({"scenario": sc, "metric": m, "min": round(mn, 4), "median": round(med, 4), "max": round(mx, 4)})
        plot_data[m]["min"].append(mn)
        plot_data[m]["median"].append(med)
        plot_data[m]["max"].append(mx)

with open("results/summary_median_range.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=["scenario", "metric", "min", "median", "max"])
    writer.writeheader()
    writer.writerows(summary_rows)

# Plot 2x2 figure with Median + [Min, Max] error bars
fig, axes = plt.subplots(2, 2, figsize=(12, 8))
titles = {
    "completion_time_ms": "Completion Time (ms) [Median + Min/Max]",
    "p2p_transfer_ratio": "P2P Transfer Ratio [Median + Min/Max]",
    "duplicate_chunk_count": "Total Duplicate Chunks per Run [Median + Min/Max]",
    "signaling_overhead": "Signaling Overhead Ratio [Median + Min/Max]",
}
for ax, m in zip(axes.flat, METRICS):
    meds = plot_data[m]["median"]
    low_err = [med - mn for med, mn in zip(meds, plot_data[m]["min"])]
    high_err = [mx - med for med, mx in zip(meds, plot_data[m]["max"])]
    ax.bar(SCENARIOS, meds, yerr=[low_err, high_err], capsize=6, color="#2563eb", alpha=0.85)
    ax.set_title(titles[m])
    ax.grid(axis="y", linestyle="--", alpha=0.4)

plt.tight_layout()
plt.savefig("results/p2p_casp_evaluation_plots.png", dpi=200)
print("Saved results/all_runs_metrics.csv, results/summary_median_range.csv, and results/p2p_casp_evaluation_plots.png")