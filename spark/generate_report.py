import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession

# راه اندازی اسپارک برای خواندن فایل
spark = SparkSession.builder.appName("ReportGenerator").getOrCreate()

# تابعی برای خواندن و رسم نمودار
def visualize_results(folder_name, title, output_filename):
    df = spark.read.parquet(f"./parquets/{folder_name}")
    # تبدیل به پانداس برای رسم نمودار (چون حجم دیتا کم است، راحت در رم جا می‌شود)
    pdf = df.toPandas()
    
    # رسم نمودار
    plt.figure(figsize=(10, 6))
    # فرض بر این است که دیتا دو ستون دارد (نام و مقدار)
    pdf.plot(kind='bar', x=pdf.columns[0], y=pdf.columns[1], legend=False)
    plt.title(title)
    plt.tight_layout()
    plt.savefig(f"./{output_filename}.png")
    print(f"Chart saved as {output_filename}.png")

# اجرای رسم نمودار برای Revenue
visualize_results("7_revenue_by_city", "Revenue by City", "revenue_report")
# اجرای رسم نمودار برای Top Items
visualize_results("1_top_items", "Top Ordered Items", "items_report")

spark.stop()
