# ============ GENERAL ============
docker compose ps                    # Xem container nào đang chạy
docker compose logs -f               # Xem log toàn bộ
docker compose logs -f kafka         # Xem log riêng Kafka

# ============ POSTGRESQL ============
docker exec -it dogoo-postgres psql -U dogoo -d auth_db
docker exec -it dogoo-postgres psql -U dogoo -d product_db
docker exec -it dogoo-postgres psql -U dogoo -d order_db
docker exec -it dogoo-postgres psql -U dogoo -d inventory_db
docker exec -it dogoo-postgres psql -U dogoo -d invoice_db

# List databases
docker exec -it dogoo-postgres psql -U dogoo -c "\l"

# ============ REDIS ============
docker exec -it dogoo-redis redis-cli ping
docker exec -it dogoo-redis redis-cli
# Sau đó: KEYS *, GET key, SET key value

# ============ KAFKA ============
# List topics
docker exec -it dogoo-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
docker exec -it dogoo-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic order.created

# Consume từ đầu
docker exec -it dogoo-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic order.created --from-beginning

# List consumer groups
docker exec -it dogoo-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Describe consumer group
docker exec -it dogoo-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group inventory-group

# ============ ELASTICSEARCH ============
# Health check
curl http://localhost:9200/_cluster/health

# List indices
curl http://localhost:9200/_cat/indices?v

# Search orders
curl http://localhost:9200/orders/_search

# Count documents
curl http://localhost:9200/orders/_count

# ============ KAFKA UI ============
# Mở browser: http://localhost:8090

# ============ CLEANUP ============
docker compose down              # Dừng container, giữ data
docker compose down -v           # Dừng container, xóa volume data
docker compose restart kafka     # Restart riêng Kafka
