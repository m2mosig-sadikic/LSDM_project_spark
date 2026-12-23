"""Q12: do tasks on the same machine slow each other down?"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common.loader import load_table
from common.spark_session import get_spark
from tasks.q09_peaks_vs_eviction import WINDOW, machine_capacity, machine_load

# Filters against unreliable CPI measurements
MIN_CPU = 0.005
CPI_RANGE = (0.5, 30)
# A job's average CPI is a fair reference only with enough data
MIN_RECORDS = 30
MIN_MACHINES = 5


def relative_cpi(usage, platforms):
    """CPI of each record divided by the average of its job on the same platform."""
    records = (usage
               .filter((F.col("cpu_rate") >= MIN_CPU)
                       & F.col("cycles_per_instruction").between(*CPI_RANGE))
               .join(F.broadcast(platforms), "machine_id"))
    reference = (records.groupBy("job_id", "platform_id")
                 .agg(F.avg("cycles_per_instruction").alias("job_cpi"),
                      F.count("*").alias("records"),
                      F.countDistinct("machine_id").alias("machines"))
                 .filter((F.col("records") >= MIN_RECORDS)
                         & (F.col("machines") >= MIN_MACHINES))
                 .select("job_id", "platform_id", "job_cpi"))
    return (records.join(reference, ["job_id", "platform_id"])
            .withColumn("rel_cpi", F.col("cycles_per_instruction") / F.col("job_cpi"))
            .withColumn("window", F.floor(F.col("start_time") / WINDOW))
            .withColumn("own_cpu", F.col("cpu_rate")
                        * (F.col("end_time") - F.col("start_time")) / WINDOW))


def summarise(table, group):
    return (table.groupBy(group)
            .agg(F.count("*").alias("records"),
                 F.avg("rel_cpi").alias("mean_rel_cpi"),
                 F.percentile_approx("rel_cpi", 0.5).alias("median_rel_cpi"))
            .orderBy(group))


def main():
    spark = get_spark("q12", memory="6g")

    usage = load_table(spark, "task_usage")
    machines = load_table(spark, "machine_events")
    platforms = (machines.groupBy("machine_id")
                 .agg(F.first("platform_id", ignorenulls=True).alias("platform_id")))

    # Load and number of tasks of each machine, from ALL records
    tasks = (usage.withColumn("window", F.floor(F.col("start_time") / WINDOW))
             .groupBy("machine_id", "window")
             .agg(F.approx_count_distinct(F.struct("job_id", "task_index")).alias("tasks")))
    context = (machine_load(usage)
               .join(tasks, ["machine_id", "window"])
               .join(F.broadcast(machine_capacity(machines)), "machine_id"))

    others = F.greatest(F.col("cpu_used") - F.col("own_cpu"), F.lit(0.0))
    table = (relative_cpi(usage, platforms)
             .join(context, ["machine_id", "window"])
             .select("rel_cpi",
                     # 10% steps; 100 means 100% or more
                     F.least(F.floor(others / F.col("cpus") * 10) * 10,
                             F.lit(100)).alias("neighbour_load_pct"),
                     # steps of 10 tasks; 80 means 80 or more
                     F.least(F.floor((F.col("tasks") - 1) / 10) * 10,
                             F.lit(80)).alias("neighbours"))
             .cache())

    print(f"Records analysed: {table.count()}")

    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    labels = {"neighbour_load_pct": "CPU used by neighbours (% of capacity)",
              "neighbours": "Number of neighbouring tasks"}
    for ax, (column, label) in zip(axes, labels.items()):
        result = summarise(table, column)
        result.show(20)
        data = result.toPandas()
        data = data[data.records >= 1000]  # ignore rare situations
        ax.plot(data[column], data.mean_rel_cpi, marker="o", label="mean")
        ax.plot(data[column], data.median_rel_cpi, marker="s", label="median")
        ax.set_xlabel(label)
        ax.set_xticks(data[column], [f"{int(v)}-{int(v) + 9}" for v in data[column]], fontsize=8)
    axes[0].set_ylabel("Relative CPI (higher = slower)")
    axes[0].legend()
    fig.tight_layout()
    fig.savefig("results/figures/q12_cpi_vs_neighbours.png", dpi=150)

    spark.stop()


if __name__ == "__main__":
    main()
