from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import csv
import os


def main():
    spark = SparkSession.builder.appName("query_2").master("local[2]").getOrCreate()

    try:
        # читаем все бронирования 2025 года
        bookings_2025 = spark.read \
            .option("header", True) \
            .option("inferSchema", True) \
            .csv("/opt/airflow/data/bookings_enriched.csv") \
            .filter(F.col("year") == 2025)

        top_months = (
            bookings_2025
            .groupBy("month")
            .agg(
                # считаем общее количество бронирований в каждом месяце
                F.count("*").alias("total_bookings"),
                # считаем количество отмен
                F.sum("is_canceled").alias("canceled_bookings")
            )
            # далее считаем процент отмен
            .withColumn("cancellation_pct", F.col("canceled_bookings") / F.col("total_bookings") * 100)
            # сортируем по убыванию процента отмен
            .orderBy("cancellation_pct", ascending=False)
            .limit(3)
        )

        top_months.show(truncate=False)

        # сохраняем результат
        os.makedirs("/opt/airflow/data/results", exist_ok=True)

        output_path = "/opt/airflow/data/results/query_2_canceled_percent_2025.csv"

        with open(output_path, "w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(top_months.columns)
            writer.writerows(top_months.toLocalIterator())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()