import os  # to contact with os
import requests # to make http requests
import pandas as pd
from datetime import datetime 
import json

with open("/home/jay/Desktop/ML_Final_Project/Big_data_project/youtube_config.json", "r") as f:
    config = json.load(f)

API_KEY = config["api_key"]
REGIONS = config["regions"]
MAX_RESULTS = config.get("max_results", 1000)

def fetch_trending_videos(region):
    url = f"https://www.googleapis.com/youtube/v3/videos?part=snippet,statistics&chart=mostPopular&regionCode={region}&maxResults={MAX_RESULTS}&key={API_KEY}"
    response = requests.get(url)
    data = response.json()

    videos = []
    for item in data.get("items", []):
        snippet = item.get("snippet", {})
        stats = item.get("statistics", {})
        videos.append({
            "video_id": item.get("id", ""),
            "title": snippet.get("title", ""),
            "channel": snippet.get("channelTitle", ""),
            "category": snippet.get("categoryId", ""),
            "region": region,
            "views": stats.get("viewCount", 0),
            "likes": stats.get("likeCount", 0),
            "comments": stats.get("commentCount", 0),
            "tags": ", ".join(snippet.get("tags", [])),
            "published_date": snippet.get("publishedAt", ""),
            "fetched_on": datetime.utcnow().strftime("%Y-%m-%d")
        })

    return pd.DataFrame(videos)

def save_videos(region_df, region):
    os.makedirs("/home/jay/Desktop/ML_Final_Project/Big_data_project/data/raw", exist_ok=True)
    today = datetime.utcnow().strftime("%Y-%m-%d")
    file_path = f"/home/jay/Desktop/ML_Final_Project/Big_data_project/data/raw/trending_{region}_{today}.csv"
    region_df.to_csv(file_path, index=False)
    print(f"Saved: {file_path}")

def main():
    for region in REGIONS:
        print(f"Fetching trending for: {region}")
        df = fetch_trending_videos(region)
        if not df.empty:
            save_videos(df, region)
        else:
            print("empty")

if __name__ == "__main__":
    main()
