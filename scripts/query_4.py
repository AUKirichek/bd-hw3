from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import csv
import os


def main():
    spark = SparkSession.builder.appName("query_4").master("local[2]").getOrCreate()

    try:
         # читаем только подтвержденную бронь
        bookings_not_canceled = spark.read \
            .option("header", True) \
            .option("inferSchema", True) \
            .csv("/opt/airflow/data/bookings_enriched.csv") \
            .filter(F.col("is_not_canceled") == 1) \

        # вопрос 1: средняя выручка по месяцам в разрезе года
        monthly_avg_revenue = bookings_not_canceled \
            .groupBy("year", "month") \
            .agg(F.round(F.avg("total_revenue"), 2).alias("avg_revenue")) \
            .orderBy("year", "month")

        print("Средняя выручка по годам и месяцам:")
        monthly_avg_revenue.show(monthly_avg_revenue.count(), truncate=False)

        # второй вопрос - требуемая Pivot-таблица
        pivot_revenue = monthly_avg_revenue \
            .groupBy("year") \
            .pivot("month") \
            .agg(F.first("avg_revenue"))

        # создаем итоговую строчку по средним для каждого месяца
        monthly_avg_years = bookings_not_canceled \
            .groupBy("month") \
            .agg(F.round(F.avg("total_revenue"), 2).alias("avg_revenue"))

        total_row = monthly_avg_years \
            .groupBy() \
            .pivot("month") \
            .agg(F.first("avg_revenue")) \
            .withColumn("year", F.lit("Итого"))

        # добавим итоговую строку
        pivot_revenue = pivot_revenue \
            .withColumn("year", F.col("year").cast("string")) \
            .unionByName(total_row) \
            .orderBy("year") 

        print("Сводная таблица средней выручки:")
        pivot_revenue.show(truncate=False)

        # сохраним
        os.makedirs("/opt/airflow/data/results", exist_ok=True)

        reports = {
            "query_4_monthly.csv": monthly_avg_revenue,
            "query_4_pivot.csv": pivot_revenue,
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