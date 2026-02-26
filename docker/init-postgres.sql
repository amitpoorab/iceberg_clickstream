-- Initialize Postgres database for Iceberg metadata
CREATE SCHEMA IF NOT EXISTS iceberg_metadata;
CREATE SCHEMA IF NOT EXISTS clickstream_data;

-- Table to store clickstream generation metadata
CREATE TABLE IF NOT EXISTS clickstream_data.generation_log (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(50),
    num_events BIGINT,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status VARCHAR(20),
    created_at TIMESTAMP DEFAULT NOW()
);

-- Table for user profiles
CREATE TABLE IF NOT EXISTS clickstream_data.users (
    user_id VARCHAR(50) PRIMARY KEY,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA iceberg_metadata TO postgres;
GRANT ALL PRIVILEGES ON SCHEMA clickstream_data TO postgres;
