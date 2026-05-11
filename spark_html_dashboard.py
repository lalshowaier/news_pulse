import os
import time
from datetime import datetime
from pathlib import Path

# -----------------------------
# Windows Java + Hadoop setup
# -----------------------------
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.18.8-hotspot"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["PATH"]

# This is where we will put winutils.exe
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType


BASE_DIR = Path(__file__).parent.resolve()
INCOMING_DIR = BASE_DIR / "data" / "incoming"
DASHBOARD_PATH = BASE_DIR / "dashboard.html"

INCOMING_DIR.mkdir(parents=True, exist_ok=True)

STOP_WORDS = [
    "the", "and", "for", "are", "but", "not", "you", "with", "from", "this",
    "that", "have", "has", "was", "were", "will", "about", "after", "before",
    "into", "over", "under", "between", "their", "they", "them", "his", "her",
    "she", "him", "its", "our", "out", "new", "news", "say", "says", "said",
    "how", "why", "what", "when", "where", "who", "more", "than", "been",
    "can", "could", "would", "should", "may", "might", "one", "two", "also",
    "amid", "live", "latest", "update", "updates"
]


def make_summary(top_words):
    if not top_words:
        return "Waiting for live RSS headlines. Once enough data arrives, the dashboard will summarize the strongest storylines."

    words = [row["word"] for row in top_words[:15]]
    main_words = ", ".join(words[:8])

    summary = (
        f"The current news pulse is focused on {main_words}. "
        f"The strongest storylines appear to involve global politics, conflict, public policy, and major international developments. "
        f"As new RSS headlines arrive, the dominant themes may change."
    )

    return " ".join(summary.split()[:80])


def load_reflection():
    reflection_path = BASE_DIR / "reflection.txt"

    try:
        with open(reflection_path, "r", encoding="utf-8") as file:
            return file.read()
    except FileNotFoundError:
        return "Reflection file not found."


def write_html(by_source, by_window, top_words, summary, reflection):
    max_source_count = max([row["count"] for row in by_source], default=1)

    source_html = ""
    for row in by_source:
        source = row["source"]
        count = row["count"]
        width = int((count / max_source_count) * 100)

        source_html += f"""
        <strong>{source}: {count}</strong>
        <div class="bar-bg">
            <div class="bar" style="width: {width}%;">{count}</div>
        </div>
        """

    window_html = ""
    for row in by_window:
        hour_start = row["hour_start"]
        count = row["count"]

        window_html += f"""
        <tr>
            <td>{hour_start}</td>
            <td>{count}</td>
        </tr>
        """

    words_html = ""
    for row in top_words:
        word = row["word"]
        count = row["count"]

        words_html += f"""
        <tr>
            <td>{word}</td>
            <td>{count}</td>
        </tr>
        """

    html = f"""
<!DOCTYPE html>
<html>
<head>
    <title>News Pulse Dashboard</title>
    <meta http-equiv="refresh" content="5">

    <style>
        body {{
            font-family: Arial, sans-serif;
            background: #f4f6fb;
            margin: 30px;
            color: #222;
        }}

        h1 {{
            margin-bottom: 5px;
        }}

        .subtitle {{
            color: #666;
            margin-bottom: 25px;
        }}

        .grid {{
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 25px;
        }}

        .card {{
            background: white;
            padding: 20px;
            border-radius: 14px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.08);
        }}

        .full {{
            grid-column: span 2;
        }}

        table {{
            width: 100%;
            border-collapse: collapse;
        }}

        th, td {{
            padding: 10px;
            border-bottom: 1px solid #ddd;
            text-align: left;
        }}

        .bar-bg {{
            background: #e5e7eb;
            border-radius: 8px;
            margin: 8px 0 15px;
            overflow: hidden;
        }}

        .bar {{
            background: #4f46e5;
            color: white;
            padding: 8px;
            border-radius: 8px;
            min-width: 30px;
        }}
    </style>
</head>

<body>
    <h1>News Pulse — Live Dashboard</h1>

    <div class="subtitle">
        RSS ingestion → Spark Structured Streaming → memory sinks → HTML dashboard
    </div>

    <div class="grid">

        <div class="card">
            <h2>Headline Count by Source</h2>
            {source_html if source_html else "<p>No source data yet.</p>"}
        </div>

        <div class="card">
            <h2>Headline Volume by 1-Hour Window</h2>
            <table>
                <tr>
                    <th>Hour Start</th>
                    <th>Count</th>
                </tr>
                {window_html if window_html else "<tr><td colspan='2'>No window data yet.</td></tr>"}
            </table>
        </div>

        <div class="card">
            <h2>Top 10 Keywords</h2>
            <table>
                <tr>
                    <th>Keyword</th>
                    <th>Count</th>
                </tr>
                {words_html if words_html else "<tr><td colspan='2'>No keywords yet.</td></tr>"}
            </table>
        </div>

        <div class="card">
            <h2>LLM-Style Thematic Summary</h2>
            <p>{summary}</p>
        </div>

        <div class="card full">
            <h2>Reflection</h2>
            <p>{reflection}</p>
        </div>

    </div>

    <p class="subtitle">Last updated: {datetime.now().strftime("%H:%M:%S")}</p>
</body>
</html>
"""

    with open(DASHBOARD_PATH, "w", encoding="utf-8") as file:
        file.write(html)


def main():
    incoming_path = str(INCOMING_DIR).replace("\\", "/")

    spark = (
        SparkSession.builder
        .appName("NewsPulseHTMLDashboard")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.io.native.lib.available", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    schema = StructType([
        StructField("source", StringType(), True),
        StructField("title", StringType(), True),
        StructField("url", StringType(), True),
        StructField("ts", TimestampType(), True),
    ])

    stream = (
        spark.readStream
        .schema(schema)
        .json(incoming_path)
    )

    q_source = (
        stream
        .groupBy("source")
        .count()
        .writeStream
        .outputMode("complete")
        .format("memory")
        .queryName("by_source")
        .start()
    )

    q_window = (
        stream
        .withWatermark("ts", "2 hours")
        .groupBy(F.window("ts", "1 hour"))
        .count()
        .select(
            F.col("window.start").alias("hour_start"),
            F.col("window.end").alias("hour_end"),
            F.col("count")
        )
        .writeStream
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

    q_words = (
        words
        .groupBy("word")
        .count()
        .writeStream
        .outputMode("complete")
        .format("memory")
        .queryName("top_words")
        .start()
    )

    print("Spark Structured Streaming started.")
    print(f"Watching folder: {incoming_path}")
    print("Writing dashboard.html every 5 seconds.")
    print("Open dashboard.html in your browser.")
    print("Press CTRL + C to stop.")

    time.sleep(5)

    while True:
        try:
            by_source = spark.sql(
                "SELECT source, count FROM by_source ORDER BY count DESC"
            ).collect()

            by_window = spark.sql(
                "SELECT hour_start, hour_end, count FROM by_window ORDER BY hour_start"
            ).collect()

            top_words = spark.sql(
                "SELECT word, count FROM top_words ORDER BY count DESC LIMIT 10"
            ).collect()

            top_15_words = spark.sql(
                "SELECT word, count FROM top_words ORDER BY count DESC LIMIT 15"
            ).collect()

            summary = make_summary(top_15_words)
            reflection = load_reflection()

            write_html(by_source, by_window, top_words, summary, reflection)

            print(f"dashboard.html updated at {datetime.now().strftime('%H:%M:%S')}")

            time.sleep(5)

        except KeyboardInterrupt:
            print("Stopping dashboard...")
            q_source.stop()
            q_window.stop()
            q_words.stop()
            spark.stop()
            break


if __name__ == "__main__":
    main()