"""Performance of the Q9 aggregation, changing one Spark setting at a time."""
import csv
import os
import sys
import time
from pathlib import Path
from statistics import mean, median, stdev

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from common.loader import load_table
from common.spark_session import get_spark
from tasks.q09_peaks_vs_eviction import machine_load

RESULTS = Path(__file__).resolve().parent / "results"
RUNS = 5     # timed runs per value
T95 = 2.776  # Student coefficient for a 95% interval with 5 runs
ACTIONS = 3  # times the result is used in the cache experiment

EXPERIMENTS = {
    "cores": [n for n in (1, 2, 4, 8, 12) if n <= os.cpu_count()],
    "partitions": [10, 50, 200, 1000],
    "cache": ["without", "with"],
}


def build(spark):
    """The query being timed: load of each machine per 5 minutes."""
    return machine_load(load_table(spark, "task_usage"))


def compute(df):
    """Compute the whole DataFrame without writing it anywhere."""
    df.write.format("noop").mode("overwrite").save()


def time_once(spark, experiment, value):
    """Run the query once and return the elapsed time in seconds."""
    start = time.perf_counter()
    df = build(spark)
    if experiment == "cache":
        if value == "with":
            df = df.cache()
        for _ in range(ACTIONS):
            compute(df)
    else:
        compute(df)
    seconds = time.perf_counter() - start
    spark.catalog.clearCache()
    return seconds


def measure(experiment, value):
    """Start Spark with one setting and time the query several times."""
    cores = value if experiment == "cores" else "*"
    spark = get_spark(f"q09-{experiment}-{value}", cores=cores, memory="6g")
    if experiment == "partitions":
        # Otherwise Spark merges small partitions and hides the effect
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", value)
    time_once(spark, experiment, value)  # warm-up, not recorded
    times = [time_once(spark, experiment, value) for _ in range(RUNS)]
    spark.stop()
    return times


def plot(experiment, results):
    """Bar chart of the mean times with their 95% confidence intervals."""
    labels = [str(value) for value in results]
    means = [mean(t) for t in results.values()]
    errors = [T95 * stdev(t) / len(t) ** 0.5 for t in results.values()]
    plt.figure(figsize=(6, 4))
    plt.bar(labels, means, yerr=errors, capsize=4)
    plt.xlabel(experiment)
    plt.ylabel(f"Mean time of {RUNS} runs (s), 95% CI")
    plt.title("Q9")
    plt.tight_layout()
    plt.savefig(RESULTS / f"q09_{experiment}.png", dpi=150)


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in EXPERIMENTS:
        sys.exit(f"Give one experiment among: {', '.join(EXPERIMENTS)}")
    experiment = sys.argv[1]
    RESULTS.mkdir(exist_ok=True)

    results = {}
    for value in EXPERIMENTS[experiment]:
        results[value] = measure(experiment, value)
        print(f"{experiment}={value}: median {median(results[value]):.1f} s")

    with open(RESULTS / f"q09_{experiment}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([experiment, "run", "seconds"])
        for value, times in results.items():
            writer.writerows((value, i, f"{t:.3f}") for i, t in enumerate(times, 1))
    plot(experiment, results)


if __name__ == "__main__":
    main()
