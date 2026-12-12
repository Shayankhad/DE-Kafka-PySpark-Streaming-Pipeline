"""Generate PNG visual reports from Spark batch Parquet outputs."""

import os
import re
import sys
import unicodedata
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

if __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.config import FIGURES_DIR, PARQUETS_DIR, ensure_dirs

sns.set_theme(style="whitegrid", palette="viridis")
plt.rcParams["font.family"] = "sans-serif"

FULL_DATA_FOLDERS = ["4_hourly_patterns", "5_peak_hours", "6_offpeak_hours"]


def sanitize_label(text) -> str:
    if not isinstance(text, str):
        return str(text)
    text = unicodedata.normalize("NFKC", text)
    text = re.sub(r"[\x00-\x1f\x7f-\x9f]", "", text)
    text = re.sub(r"[^\x00-\x7F]+", "", text)
    return text.strip()


def generate_report() -> None:
    ensure_dirs()
    folders = [
        f
        for f in os.listdir(PARQUETS_DIR)
        if os.path.isdir(PARQUETS_DIR / f)
    ]

    for folder in sorted(folders):
        pdf = pd.read_parquet(PARQUETS_DIR / folder)

        if folder == "4_hourly_patterns":
            all_hours = pd.DataFrame({"order_hour": list(range(24))})
            pdf = (
                all_hours.merge(
                    pdf, left_on="order_hour", right_on=pdf.columns[0], how="left"
                )
                .fillna(0)
            )
            pdf = pdf[["order_hour", pdf.columns[-1]]]
            pdf.columns = ["hour", "count"]

        cat_cols = pdf.select_dtypes(include=["object"]).columns
        if len(cat_cols) > 0:
            pdf[cat_cols[0]] = pdf[cat_cols[0]].apply(sanitize_label)

        if folder not in FULL_DATA_FOLDERS and len(pdf) > 20:
            pdf = pdf.head(20)

        num_cols = pdf.select_dtypes(include=["number"]).columns
        if len(num_cols) > 0 and folder != "4_hourly_patterns":
            pdf = pdf.sort_values(by=num_cols[0], ascending=True)

        plt.figure(figsize=(10, 6))

        if folder == "4_hourly_patterns":
            sns.lineplot(data=pdf, x="hour", y="count", marker="o", color="#e74c3c")
            plt.xticks(range(24))
        elif len(cat_cols) > 0:
            sns.barplot(
                data=pdf,
                x=num_cols[0],
                y=cat_cols[0],
                hue=cat_cols[0],
                palette="viridis",
                legend=False,
            )
            plt.xlabel("Count / Value")
            plt.ylabel("")
        else:
            sns.barplot(
                data=pdf,
                x=pdf.columns[0],
                y=pdf.columns[1],
                hue=pdf.columns[0],
                palette="viridis",
                legend=False,
            )
            plt.xlabel(pdf.columns[0].replace("_", " ").title())
            plt.ylabel(pdf.columns[1].replace("_", " ").title())

        plt.title(f"{folder.replace('_', ' ').title()}", fontsize=14, fontweight="bold")
        plt.tight_layout()
        plt.savefig(FIGURES_DIR / f"{folder}.png", dpi=300)
        plt.close()
        print(f"Generated & Sanitized: {folder}.png")


if __name__ == "__main__":
    generate_report()
