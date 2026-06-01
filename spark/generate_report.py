import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os
import re
import unicodedata

# تنظیمات عمومی
sns.set_theme(style="whitegrid", palette="viridis")
plt.rcParams['font.family'] = 'sans-serif'

FULL_DATA_FOLDERS = ["4_hourly_patterns", "5_peak_hours", "6_offpeak_hours"]

def sanitize_label(text):
    """پاکسازی کاراکترهای خراب و یونیکد (برای حل مشکل Mojibake)"""
    if not isinstance(text, str):
        return str(text)
    # نرمال‌سازی یونیکد
    text = unicodedata.normalize("NFKC", text)
    # حذف کاراکترهای کنترل و غیرقابل چاپ
    text = re.sub(r"[\x00-\x1f\x7f-\x9f]", "", text)
    # حذف کاراکترهای مشخص که خراب هستند (مثل Â, Ã)
    text = re.sub(r"[^\x00-\x7F]+", "", text) 
    return text.strip()

def generate_report():
    if not os.path.exists("./reports"): os.makedirs("./reports")
    folders = [f for f in os.listdir('./parquets') if os.path.isdir(f'./parquets/{f}')]
    
    for folder in folders:
        pdf = pd.read_parquet(f'./parquets/{folder}')
        
        # ۱. منطق اختصاصی ساعت‌ها (Zero-filling)
        if folder == "4_hourly_patterns":
            all_hours = pd.DataFrame({"order_hour": list(range(24))})
            # ستون اول همیشه ساعت است
            pdf = all_hours.merge(pdf, left_on="order_hour", right_on=pdf.columns[0], how="left").fillna(0)
            pdf = pdf[["order_hour", pdf.columns[-1]]]
            pdf.columns = ["hour", "count"]
        
        # ۲. پاکسازیِ نام‌ها (برای حل مشکل 2_top_restaurants)
        cat_cols = pdf.select_dtypes(include=['object']).columns
        if len(cat_cols) > 0:
            pdf[cat_cols[0]] = pdf[cat_cols[0]].apply(sanitize_label)

        # ۳. اعمال محدودیت برای گزارش‌های شلوغ
        if folder not in FULL_DATA_FOLDERS and len(pdf) > 20:
            pdf = pdf.head(20)

        # ۴. سورت کردن داده‌ها (برای اینکه نمودارها همیشه از بزرگ به کوچک باشند)
        num_cols = pdf.select_dtypes(include=['number']).columns
        if len(num_cols) > 0 and folder != "4_hourly_patterns":
            pdf = pdf.sort_values(by=num_cols[0], ascending=True) # صعودی چون barplot افقی است

        # ۵. ترسیم کاملاً داینامیک
        plt.figure(figsize=(10, 6))
        
        if folder == "4_hourly_patterns":
            sns.lineplot(data=pdf, x="hour", y="count", marker='o', color='#e74c3c')
            plt.xticks(range(24))
        
        elif len(cat_cols) > 0:
            # حالت معمول: یک ستون متنی و یک ستون عددی
            sns.barplot(data=pdf, x=num_cols[0], y=cat_cols[0], hue=cat_cols[0], palette="viridis", legend=False)
            plt.xlabel("Count / Value")
            plt.ylabel("")
        
        else:
            # حالت عددی خالص
            sns.barplot(data=pdf, x=pdf.columns[0], y=pdf.columns[1], hue=pdf.columns[0], palette="viridis", legend=False)
            plt.xlabel(pdf.columns[0].replace('_', ' ').title())
            plt.ylabel(pdf.columns[1].replace('_', ' ').title())

        plt.title(f"{folder.replace('_', ' ').title()}", fontsize=14, fontweight='bold')
        plt.tight_layout()
        plt.savefig(f"./reports/{folder}.png", dpi=300)
        plt.close()
        print(f"✅ Generated & Sanitized: {folder}.png")

if __name__ == "__main__":
    generate_report()
