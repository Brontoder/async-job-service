.PHONY: up down logs build test topics ui

up:
	docker compose up -d --build --wait

down:
	docker compose down

logs:
	docker compose logs -f

build:
	./mvnw clean verify

test:
	./mvnw test

topics:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

ui:
	@echo "Kafka UI: http://localhost:8090"