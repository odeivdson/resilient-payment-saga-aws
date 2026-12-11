.PHONY: up down e2e test tf-validate

up:
	docker compose up -d --build --wait

down:
	docker compose down -v

e2e:
	chmod +x tests/e2e_smoke.sh && ./tests/e2e_smoke.sh

test:
	dotnet test src/OrderApi/OrderApi.slnx
	cd src/OutboxRelay && go test -v ./...
	cd src/PaymentWorker && go test -v ./...

tf-validate:
	cd infra/terraform && terraform init -backend=false && terraform fmt -check -recursive && terraform validate
