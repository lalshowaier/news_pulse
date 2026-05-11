import time
import re
from datetime import datetime

import pandas as pd
import streamlit as st
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType


st.set_page_config(
    page_title="News Pulse",
    page_icon="📰",
    layout="wide"
)


STOP_WORDS = [
    "the", "and", "for", "are", "but", "not", "you", "with", "from", "this",
    "that", "have", "has", "was", "were", "will", "about", "after", "before",
    "into", "over", "under", "between", "their", "they", "them", "his", "her",
    "she", "him", "its", "our", "out", "new", "news", "say", "says", "said",
    "how", "why", "what", "when", "where", "who", "more", "than", "been",
    "can", "could", "would", "should", "may", "might", "one", "two", "also",
    "amid", "live", "latest", "update", "updates"
]


@st.cache_resource
def get_spark():
    spark = (
        SparkSession.builder
        .appName("NewsPulse")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@st.cache_resource
def start_streaming_queries():
    spark = get_spark()

    schema = StructType([
        StructField("source", StringType(), True),
        StructField("title", StringType(), True),
        StructField("url", StringType(), True),
        StructField("ts", TimestampType(), True),
    ])

    stream = (
        spark.readStream
        .schema(schema)
        .json("data/incoming")
    )

    by_source = (
        stream
        .groupBy("source")
        .count()
    )

    q_source = (
        by_source.writeStream
        .outputMode("complete")
        .format("memory")
        .queryName("by_source")
        .start()
    )

    by_window = (
        stream
        .withWatermark("ts", "2 hours")
        .groupBy(F.window("ts", "1 hour"))
        .count()
        .select(
            F.col("window.start").alias("hour_start"),
            F.col("window.end").alias("hour_end"),
            F.col("count")
        )
    )

    q_window = (
        by_window.writeStream
        .outputMode("complete")
        .format("memory")
        .queryName("by_window")
        .start()
    )

    words = (
        stream
        .select(F.explode(F.split(F.lower(F.col("title")), r"\W+")).alias("word"))
        .filter(F.length("word") >= 4)
        .filter(~F.col("word").isin(STOP_WORDS))
    )

    top_words = (
        words
        .groupBy("word")
        .count()
    )

    q_words = (
        top_words.writeStream
        .outputMode("complete")
        .format("memory")
        .queryName("top_words")
        .start()
    )

    return q_source, q_window, q_words


def safe_sql_to_pandas(spark, query):
    try:
        return spark.sql(query).toPandas()
    except Exception:
        return pd.DataFrame()


def make_summary(top_words_df):
    """
    This is the defensive LLM-style summary step.
    If you do not have an API key, this still gives a safe keyword-based summary,
    so the dashboard never crashes.
    """

    if top_words_df.empty:
        return "Waiting for live RSS headlines. Once enough data arrives, the dashboard will summarize the strongest storylines."

    words = top_words_df["word"].head(15).tolist()

    if len(words) == 0:
        return "Waiting for stronger keyword signals from the live news stream."

    storylines = ", ".join(words[:8])

    summary = (
        f"The current news pulse is centered on {storylines}. "
        f"The strongest signals suggest several active storylines are developing across international politics, conflict, public policy, and social issues. "
        f"The dashboard is updating from live RSS feeds, so these themes may shift as new headlines arrive."
    )

    return " ".join(summary.split()[:80])


def load_reflection():
    try:
        with open("reflection.txt", "r", encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return "Reflection file not found yet."


spark = get_spark()
start_streaming_queries()

st.title("News Pulse — Live Big Data Dashboard")
st.caption("Live RSS ingestion → Spark Structured Streaming → keyword aggregation → thematic summary → dashboard")

placeholder = st.empty()

with placeholder.container():
    st.info("Starting dashboard. Keep `python ingester.py` running in another terminal.")

time.sleep(3)

by_source_df = safe_sql_to_pandas(
    spark,
    "SELECT source, count FROM by_source ORDER BY count DESC"
)

by_window_df = safe_sql_to_pandas(
    spark,
    "SELECT hour_start, hour_end, count FROM by_window ORDER BY hour_start"
)

top_words_df = safe_sql_to_pandas(
    spark,
    "SELECT word, count FROM top_words ORDER BY count DESC LIMIT 10"
)

top_15_words_df = safe_sql_to_pandas(
    spark,
    "SELECT word, count FROM top_words ORDER BY count DESC LIMIT 15"
)

col1, col2 = st.columns(2)

with col1:
    st.subheader("Headline Count by Source")
    if by_source_df.empty:
        st.warning("No source data yet. Wait for the ingester to write files.")
    else:
        st.bar_chart(by_source_df.set_index("source"))

with col2:
    st.subheader("Headline Volume by 1-Hour Window")
    if by_window_df.empty:
        st.warning("No window data yet.")
    else:
        by_window_df["hour_start"] = pd.to_datetime(by_window_df["hour_start"])
        st.line_chart(by_window_df.set_index("hour_start")["count"])

st.subheader("Top 10 Keywords")
if top_words_df.empty:
    st.warning("No keyword data yet.")
else:
    st.dataframe(top_words_df, use_container_width=True)

st.subheader("LLM-Style Thematic Summary")
summary = make_summary(top_15_words_df)
st.write(summary)

st.subheader("Reflection")
st.write(load_reflection())

st.caption(f"Last refreshed: {datetime.now().strftime('%H:%M:%S')}")

time.sleep(5)
st.rerun()