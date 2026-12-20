from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import csv
import os


def main():
    spark = SparkSession.builder.appName("query_5").master("local[2]").getOrCreate()

    try:
        # брони по фильтру постоянных гостей
        repeated_bookings = spark.read \
            .option("header", True) \
            .option("inferSchema", True) \
            .csv("/opt/airflow/data/bookings_enriched.csv") \
            .filter(F.col("repeated_guest") == 1)

        # считаем статистики по броням постоянных гостей
        stats = repeated_bookings.agg(
            # количество
            F.count("*").alias("total_bookings"),
            # общая выручка
            F.round(F.sum("total_revenue"), 2).alias("repeated_total_revenue"),
            # средняя выручка
            F.round(F.avg("total_revenue"), 2).alias("avg_revenue"),
            # медиана выручки
            F.round(F.median("total_revenue"), 2).alias("median_revenue")
        )

        # топ-5 бронирований по выручке постоянных гостей
        top_bookings = repeated_bookings \
            .orderBy(F.col("total_revenue").desc()) \
            .limit(5)

        # добавим посчитанные статистики ко всем строчкам и посчитаем доп сведения
        top_bookings = top_bookings\
            .crossJoin(stats)\
            .withColumn("share_pct", F.round(F.col("total_revenue") / F.col("repeated_total_revenue") * 100, 4)) \
            .withColumn("diff_from_avg", F.round(F.col("total_revenue") - F.col("avg_revenue"), 2)) \
            .withColumn("diff_from_median", F.round(F.col("total_revenue") - F.col("median_revenue"), 2)) \
            .select("ID", "client_ID", "total_revenue", "share_pct", "avg_revenue", "median_revenue", "diff_from_avg", "diff_from_median") \
            .orderBy(F.col("total_revenue").desc())

        print("Статистика:")
        stats.show(truncate=False)

        print("Топ-5 бронирований:")
        top_bookings.show(truncate=False)

        # сохраним
        os.makedirs("/opt/airflow/data/results", exist_ok=True)

        reports = {
            "query_5_stats.csv": stats,
            "query_5_top_bookings.csv": top_bookings,
        }

        for filename, table in reports.items():
            path = f"/opt/airflow/data/results/{filename}"
            with open(path, "w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(table.columns)
                writer.writerows(table.toLocalIterator())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()