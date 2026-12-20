.PHONY: up down send test demo benchmark

up:
	docker compose up -d --build

down:
	docker compose down

send: up
	docker exec afaos_orchestrator python3 trigger.py

test: up
	docker exec afaos_orchestrator python3 test_orchestrator.py

demo:
	bash demo.sh

benchmark:
	docker compose up -d redis
	docker compose build orchestrator
	docker compose run --rm --no-deps orchestrator python3 benchmark.py
