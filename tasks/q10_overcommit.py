"""Q10: how often are the resources of a machine over-committed?"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common.loader import DATA_DIR, get_schema, load_table
from common.spark_session import get_spark
from tasks.q09_peaks_vs_eviction import WINDOW, machine_capacity


def load_all_task_events(spark):
    """Sample plus earlier parts, so that long-running tasks have a request."""
    folders = [str(DATA_DIR / "task_events_history"), str(DATA_DIR / "task_events")]
    return spark.read.csv(folders, schema=get_schema("task_events"),
                          header=False, pathGlobFilter="*.csv.gz")


def task_requests(events):
    """CPU and memory requested by each task."""
    return (events
            .filter(F.col("cpu_request").isNotNull()
                    & F.col("memory_request").isNotNull())
            .groupBy("job_id", "task_index")
            .agg(F.max("cpu_request").alias("cpu_request"),
                 F.max("memory_request").alias("memory_request")))


def running_tasks(usage):
    """Tasks running on each machine at the middle of each 5-minute window."""
    window = F.ceil((F.col("start_time") - WINDOW / 2) / WINDOW)
    return (usage
            .withColumn("window", window)
            .filter((F.col("window") + 0.5) * WINDOW < F.col("end_time"))
            .select("machine_id", "window", "job_id", "task_index")
            .dropDuplicates())


def main():
    spark = get_spark("q10", memory="6g")

    tasks = (running_tasks(load_table(spark, "task_usage"))
             .join(task_requests(load_all_task_events(spark)),
                   ["job_id", "task_index"], "left")
             .cache())
    known = tasks.agg(F.avg(F.col("cpu_request").isNotNull().cast("int"))).first()[0]
    print(f"Running tasks with a known request: {known:.1%}")

    capacity = machine_capacity(load_table(spark, "machine_events"))
    machines = (tasks.groupBy("machine_id", "window")
                .agg(F.sum("cpu_request").alias("cpu"),
                     F.sum("memory_request").alias("mem"))
                .join(F.broadcast(capacity), "machine_id")
                .select("machine_id",
                        (F.col("cpu") / F.col("cpus")).alias("cpu_ratio"),
                        (F.col("mem") / F.col("memory")).alias("mem_ratio"))
                .cache())

    cpu, mem = F.col("cpu_ratio") > 1, F.col("mem_ratio") > 1
    conditions = {"cpu": cpu, "memory": mem, "either": cpu | mem, "both": cpu & mem}
    print("Share of (machine, window) pairs over-committed:")
    machines.agg(*[F.avg(c.cast("int")).alias(n) for n, c in conditions.items()]).show()
    print("Share of machines over-committed at least once:")
    (machines.groupBy("machine_id")
     .agg(*[F.max(c.cast("int")).alias(n) for n, c in conditions.items()])
     .agg(*[F.avg(n).alias(n) for n in conditions]).show())
    machines.select("cpu_ratio", "mem_ratio").summary().show()

    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, ratio, name in zip(axes, ["cpu_ratio", "mem_ratio"], ["CPU", "Memory"]):
        step = F.least(F.floor(F.col(ratio) * 10) * 10, F.lit(200))  # 200 = 200% or more
        data = machines.groupBy(step.alias("pct")).count().orderBy("pct").toPandas()
        ax.bar(data["pct"] + 5, data["count"] / data["count"].sum() * 100, width=9)
        ax.axvline(100, color="red", linestyle="--")
        ax.set_xlabel(f"{name} requested (% of capacity)")
    axes[0].set_ylabel("Share of (machine, window) pairs (%)")
    fig.tight_layout()
    fig.savefig("results/figures/q10_overcommit.png", dpi=150)

    spark.stop()


if __name__ == "__main__":
    main()
