.PHONY: build log execute clean reset

build:
	docker-compose up -d --build

log:
	docker logs -f cityride-python-app

clean:
	docker-compose down

execute: build log

reset: clean execute
