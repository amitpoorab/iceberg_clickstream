# Configuration Guide

Customize the Iceberg Clickstream Platform to suit your needs.

## Environment Variables

Edit `docker-compose.yml` to modify:

### MinIO Settings
```yaml
minio:
  environment:
    MINIO_ROOT_USER: admin          # Change username
    MINIO_ROOT_PASSWORD: password   # Change password
```

### Polaris Settings
```yaml
polaris:
  environment:
    POLARIS_BOOTSTRAP_CREDENTIALS: POLARIS,root,secret  # Change credentials
    AWS_REGION: us-east-1           # Change AWS region
```

### Postgres Settings
```yaml
postgres:
  environment:
    POSTGRES_USER: postgres         # Change username
    POSTGRES_PASSWORD: postgres     # Change password
    POSTGRES_DB: iceberg            # Change database name
```

### Spark Settings
```yaml
spark:
  environment:
    AWS_REGION: us-east-1
    AWS_ACCESS_KEY_ID: admin
    AWS_SECRET_ACCESS_KEY: password
```

## Data Generation Configuration

### Number of Events

Edit `scripts/generate_clickstream_data.py`:

```python
# Line ~120
num_events = 100000  # Change this number
```

### Event Distribution

Edit `scripts/clickstream_generator.py` to customize:

```python
# Add more pages
PAGES = [
    "/",
    "/products",
    "/custom-page",  # Add your pages
]

# Add more countries
COUNTRIES = ["US", "UK", "CA", "AU", "DE", "YOUR_COUNTRY"]

# Add more event types
EVENT_TYPES = ["page_view", "click", "scroll", "custom_event"]
```

### Event Probabilities

Adjust event generation in `ClickstreamGenerator`:

```python
def generate_event(self, base_time: datetime) -> ClickEvent:
    # Modify bounce rate probability
    is_bounce=random.random() < 0.3,  # Change 0.3 to desired probability
    
    # Modify page load time range
    page_load_time_ms=random.randint(500, 5000),  # Adjust range
```

## Service Configuration

### Spark Memory

To increase Spark memory, edit `docker-compose.yml`:

```yaml
spark:
  environment:
    SPARK_DRIVER_MEMORY: "4g"
    SPARK_EXECUTOR_MEMORY: "4g"
```

### Postgres Persistence

To use persistent Postgres storage:

```yaml
postgres:
  volumes:
    - postgres_data:/var/lib/postgresql/data
    # Add persistent volume:
    - /path/to/backup:/backup
```

### MinIO Persistence

To change MinIO data location:

```yaml
minio:
  volumes:
    - /path/to/data:/data  # Use external path instead of minio_data
```

## S3 Bucket Configuration

Edit `docker/init-polaris.sh` to create custom buckets:

```bash
# Create custom buckets
mc mb minio/my-warehouse --ignore-existing
mc mb minio/raw-data --ignore-existing

# Set access policies
mc anonymous set download minio/my-warehouse
```

## Polaris Catalog Configuration

Edit `docker/init-polaris.sh` to customize:

```bash
# Create custom catalog
curl -X POST "$BASE_URL/catalogs" \
  -u "$CREDENTIALS" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "my_catalog",
      "properties": {
        "warehouse": "s3://my-warehouse",
        "s3.endpoint": "http://minio:9000"
      }
    }
  }'
```

## Database Schema Configuration

Edit `docker/init-postgres.sql` to add custom tables:

```sql
CREATE TABLE IF NOT EXISTS custom_metadata (
    id SERIAL PRIMARY KEY,
    key VARCHAR(255),
    value TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);
```

## Makefile Customization

Extend `Makefile` with custom targets:

```makefile
# Add custom target
custom-query:
	@echo "Running custom query..."
	docker-compose exec spark spark-sql -e "SELECT * FROM polaris.clickstream.events LIMIT 5"

# Add custom data generation with specific parameters
generate-small:
	NUM_EVENTS=1000 docker-compose exec spark python scripts/generate_clickstream_data.py
```

## Performance Tuning

### For Large Datasets (>10M events)

1. **Increase Spark resources:**
```yaml
spark:
  environment:
    SPARK_DRIVER_MEMORY: "8g"
    SPARK_EXECUTOR_MEMORY: "8g"
```

2. **Enable data partitioning:**
Edit `generate_clickstream_data.py`:
```python
df.writeTo(table_name) \
    .partitionedBy("country", "event_type") \
    .append()
```

3. **Use compression:**
```python
spark.conf.set("spark.sql.iceberg.parquet.compression", "snappy")
```

### For Faster Queries

1. **Enable Iceberg statistics:**
```sql
CALL polaris.system.refresh_materialized_views('clickstream.events');
```

2. **Create indexes:**
```sql
-- Create hidden partition
ALTER TABLE polaris.clickstream.events 
ADD PARTITION FIELD hour(timestamp);
```

## Monitoring Configuration

### Enable Spark Logging

Edit `docker-compose.yml`:

```yaml
spark:
  environment:
    SPARK_LOG_LEVEL: "INFO"
```

### Monitor Resource Usage

```bash
# Watch Docker stats
docker stats

# Check individual service logs
docker-compose logs -f <service_name>
```

## Security Configuration

### Change Default Credentials

**For Production:**

1. Change Polaris credentials:
```yaml
POLARIS_BOOTSTRAP_CREDENTIALS: POLARIS,your_user,your_secure_password
```

2. Change MinIO credentials:
```yaml
MINIO_ROOT_USER: secure_username
MINIO_ROOT_PASSWORD: secure_password
```

3. Change Postgres credentials:
```yaml
POSTGRES_USER: secure_user
POSTGRES_PASSWORD: secure_password
```

4. Update in scripts:
```python
.config("spark.sql.catalog.polaris.credential", "your_user:your_password")
```

### Enable Authentication

Uncomment in `docker-compose.yml`:
```yaml
# spark:
#   environment:
#     JUPYTER_TOKEN: "your_secure_token"
```

## Network Configuration

### Change Network Name

Edit `docker-compose.yml`:

```yaml
networks:
  default:
    name: my-custom-network
```

### Expose Services to External Network

```yaml
polaris:
  ports:
    - "0.0.0.0:8181:8181"  # Expose to all interfaces
```

## Backup & Recovery

### Backup Postgres

```bash
docker-compose exec postgres pg_dump -U postgres iceberg > backup.sql
```

### Restore Postgres

```bash
docker-compose exec postgres psql -U postgres iceberg < backup.sql
```

### Backup MinIO Data

```bash
docker cp clickstream-minio:/data ./backup_data
```

## Troubleshooting Configuration Issues

### Check Current Configuration

```bash
# View docker-compose setup
docker-compose config

# Check service environment
docker-compose exec <service> env
```

### Validate YAML

```bash
# Validate docker-compose.yml
docker-compose config

# Check if any errors
echo $?  # 0 = valid, non-zero = invalid
```

See README.md for more information.
