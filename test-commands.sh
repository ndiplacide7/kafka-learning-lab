#!/usr/bin/env bash
# =============================================================================
# 🧪 test-commands.sh — Quick reference for all Kafka Learning Lab experiments
# =============================================================================
# Make executable: chmod +x test-commands.sh
# Run any command by copy-pasting it, or run this script to run ALL experiments.
#
# Prerequisites:
#   - Docker Compose running: docker compose up -d
#   - Spring Boot app running: mvn spring-boot:run

BASE_URL="http://localhost:8080/api/orders"
KAFKA_UI="http://localhost:8085"

echo ""
echo "╔═══════════════════════════════════════════════════╗"
echo "║     🧪  Kafka Learning Lab — Test Runner          ║"
echo "╚═══════════════════════════════════════════════════╝"
echo ""

# Helper function
run_experiment() {
  local name="$1"
  local desc="$2"
  local cmd="$3"

  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "🔬 EXPERIMENT: $name"
  echo "📝 Purpose: $desc"
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "Running: $cmd"
  echo ""
  eval "$cmd"
  echo ""
  sleep 2
}

# =============================================================================
# EXPERIMENT 1: Basic message flow
# =============================================================================
run_experiment \
  "Basic Flow" \
  "Send one order and watch it travel through Kafka producer → topic → consumer" \
  "curl -s -X POST '$BASE_URL/quick?customerId=CUST-001&product=MacBook+Pro' | python3 -m json.tool 2>/dev/null || curl -s -X POST '$BASE_URL/quick?customerId=CUST-001&product=MacBook+Pro'"

# =============================================================================
# EXPERIMENT 2: Partition routing — same customer
# =============================================================================
run_experiment \
  "Partition Routing (Same Customer)" \
  "All 3 orders should land on the SAME partition (same key = same partition)" \
  "for i in 1 2 3; do curl -s -X POST '$BASE_URL/quick?customerId=CUST-001&product=Item\$i' > /dev/null && echo \"Sent order \$i for CUST-001\"; sleep 0.5; done"

# =============================================================================
# EXPERIMENT 3: Partition routing — different customers
# =============================================================================
run_experiment \
  "Partition Routing (Different Customers)" \
  "Orders for different customers should (likely) land on different partitions" \
  "for i in 1 2 3; do curl -s -X POST '$BASE_URL/quick?customerId=CUST-00\$i' > /dev/null && echo \"Sent order for CUST-00\$i\"; sleep 0.5; done"

# =============================================================================
# EXPERIMENT 4: Burst — parallelism demo
# =============================================================================
run_experiment \
  "Order Burst (Parallelism)" \
  "9 orders → distributed across 3 partitions → 3 threads process simultaneously" \
  "curl -s -X POST '$BASE_URL/burst?count=9&customerId=BURST' | python3 -m json.tool 2>/dev/null || curl -s -X POST '$BASE_URL/burst?count=9&customerId=BURST'"

# =============================================================================
# EXPERIMENT 5: Full custom order (JSON body)
# =============================================================================
run_experiment \
  "Custom Order (Full JSON)" \
  "POST a complete order object with multiple items" \
  "curl -s -X POST '$BASE_URL' \
    -H 'Content-Type: application/json' \
    -d '{
      \"customerId\": \"CUST-KIGALI\",
      \"customerName\": \"Placide\",
      \"region\": \"AFRICA\",
      \"items\": [
        {\"productId\": \"P001\", \"productName\": \"ThinkPad X1\", \"quantity\": 1, \"price\": 1299.99},
        {\"productId\": \"P002\", \"productName\": \"Mechanical Keyboard\", \"quantity\": 2, \"price\": 149.99}
      ]
    }'"

# =============================================================================
# EXPERIMENT 6: Synchronous send
# =============================================================================
run_experiment \
  "Synchronous Send" \
  "Response only returns AFTER Kafka confirms the message was stored" \
  "curl -s -X POST '$BASE_URL/sync?customerId=CUST-SYNC&product=SyncTest'"

# =============================================================================
# EXPERIMENT 7: Dead Letter Topic trigger
# =============================================================================
run_experiment \
  "Dead Letter Topic (Failure Demo)" \
  "This order will FAIL 3 times, then go to orders.DLT — watch for retry logs!" \
  "curl -s -X POST '$BASE_URL/fail' | python3 -m json.tool 2>/dev/null || curl -s -X POST '$BASE_URL/fail'"

echo "⏳ Waiting 10 seconds for DLT retries to complete..."
sleep 10

# =============================================================================
# FINAL: Stats
# =============================================================================
run_experiment \
  "Producer Statistics" \
  "How many orders were sent total, and per customer" \
  "curl -s '$BASE_URL/stats' | python3 -m json.tool 2>/dev/null || curl -s '$BASE_URL/stats'"

echo ""
echo "╔═══════════════════════════════════════════════════╗"
echo "║  ✅  All experiments complete!                    ║"
echo "║                                                   ║"
echo "║  👀 Check:                                        ║"
echo "║    • Your terminal logs for producer/consumer     ║"
echo "║    • Kafka UI: $KAFKA_UI    ║"
echo "║      → Topics → orders → Messages                 ║"
echo "║      → Topics → orders.DLT → Messages             ║"
echo "║      → Consumers → check LAG per group            ║"
echo "╚═══════════════════════════════════════════════════╝"
echo ""
