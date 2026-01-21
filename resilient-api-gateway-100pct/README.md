
# Resilient API Gateway (100% Spec Compliant)

## Features
- Distributed Token Bucket Rate Limiting (Redis)
- Circuit Breaker: CLOSED / OPEN / HALF_OPEN
- Redis Streams Eventing
- Full Docker Compose setup
- OpenAPI via FastAPI

## Run
docker-compose up --build

## Trigger
- Rate limit: send >5 requests in 10s
- Circuit open: trigger ML failures (~20%)

## Tests
pytest api-gateway/src/tests
