# iceberg_clickstream

A complete, production-ready platform for generating realistic clickstream data and loading it into Apache Iceberg tables.

## Features

✨ **Core Capabilities:**
- Realistic clickstream event generation (user behavior, device tracking, geo-location)
- Apache Iceberg table management with Polaris open catalog
- S3-compatible storage (MinIO) for data warehouse
- Jupyter notebook with PySpark for data exploration
- Docker Compose for easy deployment
- Makefile commands for common operations

📊 **Generated Data:**
- Event IDs, user IDs, session tracking
- Temporal data (timestamps, page load times, session duration)
- Device information (browser, OS, device type)
- Geolocation (country, city)
- User behavior (bounce rate, scroll depth, event types)
- Multiple event types (page views, clicks, form submissions, purchases)

## Quick Start

### 1. Start Services

```bash
make start
```

This will:
- Start Polaris catalog service
- Initialize MinIO S3 storage
- Launch PostgreSQL database
- Start Spark with Jupyter notebook

**Services will be ready in ~30 seconds**

### 2. Generate Data

```bash
make generate
```

This generates 100,000 clickstream events and loads them into Iceberg.

### 3. Access Web Interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| **Polaris Catalog** | http://localhost:8181 | root / secret |
| **MinIO Console** | http://localhost:9001 | admin / password |
| **Jupyter Notebook** | http://localhost:8888 | (no auth) |
| **Spark UI** | http://localhost:4040 | (read-only) |

### 4. Query Data

```bash
make query
```

Or use Jupyter/Spark SQL:

```python
# In Jupyter
spark.sql("SELECT COUNT(*) FROM polaris.clickstream.events").show()
spark.sql("SELECT event_type, COUNT(*) FROM polaris.clickstream.events GROUP BY event_type").show()
```

## Data Schema

The `clickstream.events` table contains:

```
event_id              STRING      - Unique event identifier
user_id               STRING      - User identifier
session_id            STRING      - Session identifier
timestamp             TIMESTAMP   - When the event occurred
event_type            STRING      - Type: page_view, click, scroll, etc.
page_url              STRING      - Current page URL
referrer_url          STRING      - Previous page URL
device_type           STRING      - desktop, mobile, tablet
browser               STRING      - Chrome, Firefox, Safari, etc.
os                    STRING      - Windows, macOS, Linux, iOS, Android
country               STRING      - 2-letter country code
city                  STRING      - City name
ip_address            STRING      - User's IP address
page_load_time_ms     INT         - Page load time in milliseconds
scroll_depth_percent  INT         - How far user scrolled (0-100%)
time_on_page_seconds  INT         - Seconds spent on page
is_bounce             BOOLEAN     - Whether session bounced
```

## Usage Examples

### Generate Sample Data

```bash
make test
```

Generates and prints 5 sample events.

### Generate Full Dataset

```bash
make generate
```

Generates 100,000 events (takes ~2-3 minutes).

### Query Data in Spark

```bash
docker-compose exec spark spark-sql
```
