# Debezium + Kafka + Postgres Lab

실시간 PostgreSQL CDC 
구성: Debezium (Kafka Connect), Kafka (KRaft), PostgreSQL A/B

## 구조
- PostgreSQL B (소스 DB) → Kafka → Debezium Connect → PostgreSQL A (타깃 DB)

## 실행
```bash
docker compose up -d
