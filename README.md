# YouTube Trending Videos Analysis Pipeline

## Project Overview

This project collects and analyzes YouTube trending video data across multiple regions to uncover content trends and viewer behavior. Using the YouTube Data API, it fetches metadata such as views, likes, categories, and channels. The pipeline stores data in a PostgreSQL database, analyzes trends over time, and applies a BERT-based classifier to predict video categories from titles.

**Project Type:** Data Analytics Pipeline  
**Duration:** Several weeks with ongoing refinements

## Key Features

- **Automated Data Collection:** Fetches trending video data for multiple countries using YouTube Data API
- **Database Storage:** PostgreSQL database with Docker containerization
- **Data Analysis:** Comprehensive trend analysis with visualizations
- **Machine Learning:** BERT-based classification for video category prediction
- **Scalable Architecture:** Extensible design for real-time analytics and larger datasets

## Use Cases

- Content trend analysis across different regions
- Viewer behavior pattern identification
- Video category prediction from titles
- Channel performance tracking
- Time-series analysis of trending content

## Tech Stack

**Languages & Tools:**
- Python 3
- Jupyter Notebooks
- PostgreSQL (Dockerized)
- Docker & Docker Compose

**APIs & Libraries:**
- YouTube Data API v3 (`google-api-python-client`)
- Data Processing: `pandas`, `sqlalchemy`, `psycopg2`
- Visualization: `matplotlib`
- Machine Learning: `transformers`, `torch`

**Cloud Platform:**
- AWS (optional for database hosting)

## Pipeline Workflow

1. **Data Collection**
   - Python script polls YouTube Data API for trending videos
   - Retrieves metadata: title, views, likes, category, channel information
   - Supports multiple countries/regions

2. **Data Storage**
   - Stores fetched data in PostgreSQL database
   - Docker Compose setup for easy database management
   - Includes PGAdmin for database administration

3. **Data Processing & Analysis**
   - Jupyter notebooks query the database
   - Computes metrics: daily trending views, top categories, time-to-trend
   - Performs trend analysis over time

4. **Visualization**
   - Generates charts and tables for insights
   - Time-series plots of daily views by country
   - Bar charts of trending videos by category
   - Tables of top trending channels

5. **Machine Learning**
   - Trains BERT-based classifier on video titles
   - Predicts video categories from title text
   - Demonstrates correlation between titles and content categories


## Sample Outputs

**Visualizations:**
- Daily views of trending videos by country (time-series plots)
- Frequency of trending videos by category (bar charts)
- Top trending channels by number of videos (tables)

**Analytics:**
- Content trend patterns across regions
- Category distribution analysis
- Channel performance metrics

## Future Extensions

- **Automation:** Integrate with Airflow or Azure Data Factory for scheduled runs
- **Real-Time Processing:** Add streaming ingestion for live updates
- **Enhanced ML:** Multi-language and multi-label classification models
- **Dashboards:** Build interactive visualizations with Power BI or Looker Studio
- **Scalability:** Expand to handle larger datasets and additional regions