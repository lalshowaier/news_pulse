import os
import json
import time
import hashlib
from datetime import datetime, timezone

import feedparser


INCOMING_DIR = "data/incoming"
os.makedirs(INCOMING_DIR, exist_ok=True)


FEEDS = {
    "BBC World": "https://feeds.bbci.co.uk/news/world/rss.xml",
    "CNN World": "http://rss.cnn.com/rss/edition_world.rss",
    "Al Jazeera": "https://www.aljazeera.com/xml/rss/all.xml",
    "NPR": "https://feeds.npr.org/1004/rss.xml",
}


seen_urls = set()


def clean_text(text):
    if text is None:
        return ""
    return " ".join(text.replace("\n", " ").replace("\r", " ").split())


def pull_once(tick):
    rows = []

    for source, feed_url in FEEDS.items():
        try:
            feed = feedparser.parse(feed_url)

            for entry in feed.entries[:15]:
                title = clean_text(entry.get("title", ""))
                url = entry.get("link", "")

                if not title or not url:
                    continue

                if url in seen_urls:
                    continue

                seen_urls.add(url)

                rows.append({
                    "source": source,
                    "title": title,
                    "url": url,
                    "ts": datetime.now(timezone.utc).isoformat()
                })

        except Exception as e:
            print(f"Feed failed: {source} | Error: {e}")

    if not rows:
        print(f"Tick {tick}: no new rows")
        return

    unique_id = hashlib.md5(str(time.time()).encode()).hexdigest()[:8]
    path = os.path.join(INCOMING_DIR, f"batch_{tick}_{unique_id}.json")

    with open(path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    print(f"Tick {tick}: wrote {len(rows)} headlines to {path}")


if __name__ == "__main__":
    tick = 0

    print("Starting RSS ingester...")
    print("Writing JSON-lines files into data/incoming/")
    print("Press CTRL + C to stop.")

    while True:
        pull_once(tick)
        tick += 1
        time.sleep(60)