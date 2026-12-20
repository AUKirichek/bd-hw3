from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import csv
import os


def main():
    spark = SparkSession.builder.appName("query_3").master("local[2]").getOrCreate()

    try:
        # читаем только подтвержденную бронь
        bookings_not_canceled = spark.read \
            .option("header", True) \
            .option("inferSchema", True) \
            .csv("/opt/airflow/data/bookings_enriched.csv") \
            .filter(F.col("is_not_canceled") == 1)

        # первый вопрос: средний lead_time в разрезе по годам
        monthly_avg_lead_time = bookings_not_canceled \
            .groupBy("year", "month") \
            .agg(F.avg("lead_time").alias("avg_lead_time")) \
            .orderBy("year", "month")

        print("Среднее время ожидания по годам и месяцам:")
        monthly_avg_lead_time.show(monthly_avg_lead_time.count(), truncate=False)

        # второй вопрос: сатистика по сегементам для lead_time, дополнительно посчитаем общее количество,
        # медиану, минимум, максимум
        segment_lead_time = bookings_not_canceled \
            .groupBy("market_segment") \
            .agg(
                F.count("*").alias("total_bookings"),
                F.avg("lead_time").alias("avg_lead_time"),
                F.median("lead_time").alias("median_lead_time"),
                F.min("lead_time").alias("min_lead_time"),
                F.max("lead_time").alias("max_lead_time")
            )

        print("Статистика времени ожидания по сегментам:")
        segment_lead_time.show(segment_lead_time.count(), truncate=False)

        # сохраним результаты
        os.makedirs("/opt/airflow/data/results", exist_ok=True)

        reports = {
            "query_3_monthly_avg.csv": monthly_avg_lead_time,
            "query_3_segments.csv": segment_lead_time,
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