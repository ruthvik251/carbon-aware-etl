import pyarrow.parquet as pq
from pathlib import Path

p = Path("data/gold/wiki_pageviews_daily/date=20260212/top_pages.parquet")
t = pq.read_table(p)
print("Schema:", t.schema)
df = t.to_pandas()
print(df.head(10))
print("Projects:", df["project"].nunique())
print("Total rows:", len(df))
print("Top 5 pages overall:")
print(df.sort_values("views", ascending=False).head(5)[["project","article","views","rank"]])
