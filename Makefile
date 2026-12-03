.PHONY: up down logs build test topics ui send-task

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

EVENT_ID ?= $(shell cat /proc/sys/kernel/random/uuid)
PAYLOAD ?= {"eventId":"$(EVENT_ID)","name":"demo","duration":1000}

send-task:
	echo '$(EVENT_ID)|$(PAYLOAD)' | docker exec -i asyncjob-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic tasks --property parse.key=true --property key.separator='|'