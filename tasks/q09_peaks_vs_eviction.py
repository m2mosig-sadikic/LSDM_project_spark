"""Q9: do task evictions coincide with resource peaks on machines?"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common.loader import load_table
from common.spark_session import get_spark

WINDOW = 300 * 10**6  # 5 minutes, in microseconds
EVICT = 2             # event type of an eviction
LAG = 1               # load is compared with evictions LAG windows later


def machine_load(usage):
    """Average CPU and memory used on each machine in each 5-minute window."""
    # A record can cover less than 5 minutes: weight it by its duration.
    share = (F.col("end_time") - F.col("start_time")) / WINDOW
    return (usage
            .withColumn("window", F.floor(F.col("start_time") / WINDOW))
            .groupBy("machine_id", "window")
            .agg(F.sum(F.col("cpu_rate") * share).alias("cpu_used"),
                 F.sum(F.col("canonical_memory_usage") * share).alias("mem_used")))


def machine_capacity(machines):
    """CPU and memory capacity of each machine."""
    return (machines.groupBy("machine_id")
            .agg(F.max("cpus").alias("cpus"), F.max("memory").alias("memory")))


def evictions_per_window(events):
    """Number of evictions on each machine in each 5-minute window."""
    return (events
            .filter((F.col("event_type") == EVICT) & F.col("machine_id").isNotNull())
            .withColumn("window", F.floor(F.col("time") / WINDOW) - LAG)
            .groupBy("machine_id", "window")
            .agg(F.count("*").alias("evictions")))


def common_windows(usage, events):
    """First and last complete windows covered by both tables."""
    u = usage.agg(F.min("start_time"), F.max("start_time")).first()
    e = events.agg(F.min("time"), F.max("time")).first()
    return max(u[0], e[0]) // WINDOW + 1, min(u[1], e[1]) // WINDOW - 1


def eviction_by_load(table, ratio):
    """Share of windows with an eviction, per 10% step of machine load."""
    load_bin = F.least(F.floor(F.col(ratio) * 10) * 10, F.lit(100))  # 100 = 100% or more
    return (table.groupBy(load_bin.alias("load_pct"))
            .agg(F.count("*").alias("windows"),
                 F.avg((F.col("evictions") > 0).cast("int")).alias("p_eviction"),
                 F.avg("evictions").alias("mean_evictions"))
            .orderBy("load_pct"))


def main():
    spark = get_spark("q09", memory="6g")

    usage = load_table(spark, "task_usage")
    events = load_table(spark, "task_events")
    capacity = machine_capacity(load_table(spark, "machine_events"))

    first, last = common_windows(usage, events)
    print(f"Common period: {(last - first + 1) / 12:.1f} hours")

    table = (machine_load(usage)
             .filter(F.col("window").between(first, last))
             .join(F.broadcast(capacity), "machine_id")
             .withColumn("cpu_ratio", F.col("cpu_used") / F.col("cpus"))
             .withColumn("mem_ratio", F.col("mem_used") / F.col("memory"))
             .join(evictions_per_window(events), ["machine_id", "window"], "left")
             .fillna(0, subset=["evictions"])
             .cache())

    over = table.filter(F.col("cpu_ratio") > 1).count()
    print(f"Windows with CPU above capacity: {over / table.count():.2%}")

    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, ratio, name in zip(axes, ["cpu_ratio", "mem_ratio"], ["CPU", "Memory"]):
        result = eviction_by_load(table, ratio)
        result.show(20)
        data = result.toPandas()
        data = data[data.windows >= 1000]  # too few windows = unreliable rate
        ax.bar(data.load_pct, data.p_eviction * 100, width=8)
        ax.set_xlabel(f"{name} load (% of capacity)")
    axes[0].set_ylabel("Windows with an eviction (%)")
    fig.tight_layout()
    fig.savefig(f"results/figures/q09_eviction_vs_load_lag{LAG}.png", dpi=150)

    spark.stop()


if __name__ == "__main__":
    main()
