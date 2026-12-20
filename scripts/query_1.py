from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import csv
import os


def main():
    # создадим спарк
    spark = SparkSession.builder.appName("query_1").master("local[2]").getOrCreate()

    try:
        # прочитаем таблицу с доп полями с неотмененной бронью
        bookings_not_canceled = spark.read \
            .option("header", True) \
            .option("inferSchema", True) \
            .csv("/opt/airflow/data/bookings_enriched.csv") \
            .filter(F.col("is_not_canceled") == 1)

        # первый пункт

        # рассчитаем среднее количество ночей для каждого года и месяца
        year_month_avg_nights = (
            bookings_not_canceled
            # сгруппируем по году и месяцу
            .groupBy("year", "month") 
            # посчитаем среднее для каждой группы
            .agg(F.avg("total_nights").alias('avg_nights')) 
            # отсортируем по возрастанию года и месяца
            .orderBy("year", "month")
        )

        # второй пункт
        # задаём месяцы, которые входят в окно
        window_3_months = Window.partitionBy("year").orderBy("month").rangeBetween(-2, 0)

        # добавляем среднее по расчетам внутри окна
        year_month_avg_nights = year_month_avg_nights.withColumn("moving_avg_3m", F.avg("avg_nights").over(window_3_months))

        print("Средняя продолжительность и скользящее среднее по годам + месяцам:")
        year_month_avg_nights.show(year_month_avg_nights.count(), truncate=False)

        # третий пункт

        min_max_lim = year_month_avg_nights.agg(F.min("avg_nights").alias("min_avg"), F.max("avg_nights").alias("max_avg")).first()
        # месяцы с минимальной длительностью
        min_months = year_month_avg_nights.filter(F.col("avg_nights") == min_max_lim["min_avg"]).select("year", "month", "avg_nights")
        # месяцы с максимальной длительностью
        max_months = year_month_avg_nights.filter(F.col("avg_nights") == min_max_lim["max_avg"]).select("year", "month", "avg_nights")


        print("Месяцы с минимальной длительностью:")
        min_months.show(min_months.count(), truncate=False)

        print("Месяцы с максимальной длительностью:")
        max_months.show(max_months.count(), truncate=False)

        # четвертый пункт
        room_type_avg_nights = (
            bookings_not_canceled
            # группы по типам комнаты
            .groupBy('room_type')
            # посчитаем среднее для каждой группы 
            .agg(F.avg("total_nights").alias("avg_nights"))
        )

        print("Средняя продолжительность по типам номеров:")
        room_type_avg_nights.show(room_type_avg_nights.count(), truncate=False)

    
        os.makedirs("/opt/airflow/data/results", exist_ok=True)
        # имя файла для каждой таблицы
        reports = {
            "query_1_monthly.csv": year_month_avg_nights,
            "query_1_min_months.csv": min_months,
            "query_1_max_months.csv": max_months,
            "query_1_room_types.csv": room_type_avg_nights,
        }

        # сохранение результатов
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