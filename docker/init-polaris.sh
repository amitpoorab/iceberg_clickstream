#!/bin/sh

# Initialize Polaris catalog for Iceberg tables

BASE_URL="http://polaris:8181/api/catalog"
CREDENTIALS="root:secret"

echo "Initializing Polaris catalog..."

# Wait for Polaris to be ready
for i in {1..30}; do
  if curl -sf -u "$CREDENTIALS" "$BASE_URL/catalogs" > /dev/null 2>&1; then
    echo "Polaris is ready"
    break
  fi
  echo "Waiting for Polaris... ($i/30)"
  sleep 1
done

# Create main catalog
echo "Creating 'demo' catalog..."
curl -X POST "$BASE_URL/catalogs" \
  -u "$CREDENTIALS" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "demo",
      "type": "ICEBERG",
      "properties": {
        "warehouse": "s3://warehouse",
        "s3.endpoint": "http://minio:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.path-style-access": "true"
      }
    }
  }' 2>/dev/null || echo "Catalog may already exist"

# Create namespace
echo "Creating 'clickstream' namespace..."
curl -X POST "$BASE_URL/catalogs/demo/namespaces" \
  -u "$CREDENTIALS" \
  -H "Content-Type: application/json" \
  -d '{
    "namespace": ["clickstream"]
  }' 2>/dev/null || echo "Namespace may already exist"

echo "Polaris initialization complete"
