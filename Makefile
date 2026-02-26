.PHONY: help start stop logs clean restart generate test query validate explore explore-data inspect-files late-arrivals

help:
	@echo "╔════════════════════════════════════════════════════════╗"
	@echo "║  Iceberg Clickstream Data Generation Platform          ║"
	@echo "╚════════════════════════════════════════════════════════╝"
	@echo ""
	@echo "Available Commands:"
	@echo ""
	@echo "  make start               Start all services"
	@echo "  make stop                Stop all services"
	@echo "  make restart             Restart all services"
	@echo "  make logs                Show logs"
	@echo "  make generate            Generate clickstream data"
	@echo "  make query               Query generated data"
	@echo "  make validate            Validate Iceberg data insertion"
	@echo "  make explore             Explore table structure & metadata"
	@echo "  make explore-data        View detailed data samples"
	@echo "  make late-arrivals       Run late arrivals demo"
	@echo "  make inspect-files       Show physical file structure"
	@echo "  make test                Test data generator"
	@echo "  make clean               Remove all data and volumes"
	@echo ""
	@echo "Service Endpoints:"
	@echo ""
	@echo "  Polaris Catalog:    http://localhost:8181"
	@echo "  MinIO Console:      http://localhost:9001 (admin/password)"
	@echo "  Spark Jupyter:      http://localhost:8888"
	@echo "  Spark UI:           http://localhost:4040"
	@echo "  Postgres:           localhost:5432 (postgres/postgres)"
	@echo ""

start:
	@echo "Starting services..."
	docker-compose up -d
	@echo ""
	@echo "✓ Services started"
	@echo ""
	@echo "Waiting for services to be healthy..."
	@sleep 15
	@echo ""
	@echo "Services are ready!"
	@echo ""
	@echo "  Polaris:     http://localhost:8181"
	@echo "  MinIO:       http://localhost:9001"
	@echo "  Jupyter:     http://localhost:8888"
	@echo ""

stop:
	@echo "Stopping services..."
	docker-compose stop
	@echo "✓ Services stopped"

restart: stop start

logs:
	@echo "Showing logs (Ctrl+C to exit)..."
	docker-compose logs -f

clean:
	@echo "Removing all data and volumes..."
	docker-compose down -v
	rm -rf ./data/*
	@echo "✓ Clean complete"

generate:
	@echo "Generating clickstream data..."
	@echo ""
	docker-compose exec spark spark-submit \
		--packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.0 \
		--master local[*] \
		/home/jovyan/work/scripts/generate_clickstream_data.py
	@echo ""
	@echo "✓ Data generation complete"

query:
	@echo "Querying generated data..."
	@echo ""
	docker-compose exec spark spark-submit \
		--packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.0 \
		--master local[*] \
		/home/jovyan/work/scripts/query_data.py || echo "Table not yet created. Run 'make generate' first."

late-arrivals:
	@echo "Running late arrivals demo..."
	@echo ""
	docker-compose exec spark spark-submit \
		--packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.0 \
		--master local[*] \
		/home/jovyan/work/scripts/late_arrivals_demo.py
	@echo ""
	@echo "✓ Late arrivals demo complete"

ps: status
