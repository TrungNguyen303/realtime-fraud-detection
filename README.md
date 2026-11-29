# 💳 Real-Time Fraud Detection for E-Commerce Payments

![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Spark%20Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?logo=powerbi&logoColor=black)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)

Score every payment for fraud **as it happens**, not in tomorrow's batch report. High-risk orders
can then be held **before they ship**.

A streaming pipeline built for the Real-Time Analytics course at SGH Warsaw School of Economics:
a Python producer streams synthetic payments into **Kafka**, a **Spark Structured Streaming**
engine scores each one with explainable rules, results land in **PostgreSQL**, and a
**Power BI** dashboard shows fraud activity live.

📑 [Presentation slides (PDF)](slides.pdf) · 📊 [Power BI dashboard (.pbix)](dashboard/RealTime_Fraud_Dashboard.pbix)

## Architecture

```mermaid
flowchart LR
    P["🐍 Producer<br/>producer.py<br/><i>synthetic payments</i>"] -->|JSON| T[("Kafka topic<br/><b>transactions</b>")]
    T --> E["⚡ Spark Structured Streaming<br/>fraudengine.py<br/><i>score · classify · explain</i>"]
    E -->|every transaction| PT[("PostgreSQL<br/><b>processed_transactions</b>")]
    E -->|HIGH / CRITICAL| A[("Kafka topic<br/><b>fraud_alerts</b>")]
    E -->|HIGH / CRITICAL| FA[("PostgreSQL<br/><b>fraud_alerts</b>")]
    PT --> D["📊 Power BI dashboard"]
    FA --> D
```

Everything except Power BI runs in **Docker Compose**: a Kafka broker (KRaft mode, no ZooKeeper),
PostgreSQL 16, Redis, and a Jupyter/PySpark container with the Kafka CLI tools installed.

## Fraud scoring rules

Each transaction gets points for every risk signal it shows:

| Rule | Condition | Points | Why it matters |
|---|---|:---:|---|
| High Amount | amount > 3,000 PLN | **+30** | Larger potential loss |
| New Device | `device = new_device` | **+20** | Possible account takeover |
| Different Country | transaction country ≠ customer's country | **+20** | Unusual location |
| Night Transaction | 00:00 to 05:59 | **+15** | Off-hours activity |
| Risky Merchant | electronics, gaming, travel | **+15** | Goods that are easy to resell |

| Total score | Risk level | Action |
|:---:|:---:|---|
| 0 to 29 | 🟢 LOW | Approve |
| 30 to 49 | 🟡 MEDIUM | Monitor |
| 50 to 74 | 🟠 HIGH | **Alert**: hold the order |
| 75 and up | 🔴 CRITICAL | **Alert**: hold the order |

Every result also gets a readable `fraud_reasons` string (for example
`"High Amount, New Device, Different Country"`), so an analyst can see *why* a transaction was
flagged. **No single rule can trigger an alert alone:** an alert always needs at least two signals
together.

### Example

```json
{ "amount": 4500, "currency": "PLN", "merchant_category": "electronics",
  "device": "new_device", "user_country": "Poland", "transaction_country": "Vietnam",
  "timestamp": "2026-06-01T02:15:00" }
```
→ 30 + 20 + 20 + 15 + 15 = **100 → CRITICAL**, sent to `fraud_alerts`.

## What the rules produce

A quick offline check: 100,000 transactions generated with the producer's probabilities and scored
with the engine's rules (in plain pandas, without Kafka or Spark):

<p align="center">
  <img src="images/risk_simulation.png" alt="Simulated risk levels: 75.5% LOW, 20.3% MEDIUM, 4.1% HIGH, 0.1% CRITICAL; risky-merchant and night rules fire most often among alerts" width="900">
</p>

- About **4.2% of transactions raise an alert** (HIGH or CRITICAL), with an average score of 15.9.
- The **Risky Merchant** (77%) and **Night** (70%) rules appear in most alerts, because they fire
  most often overall.
- **CRITICAL is rare** (0.14%): reaching 75 points needs at least four signals.

## Synthetic data

Real payment data is sensitive, so `producer.py` generates realistic transactions at 1 to 5 per second:

| Field | How it's generated |
|---|---|
| `amount` (PLN) | 80% between 10 and 500, 15% between 500 and 3,000, 5% between 3,000 and 10,000 |
| `device` | 90% known, 10% new |
| `transaction_country` | 85% Poland; the rest Germany, France, Spain, Netherlands, Vietnam, Nigeria, Brazil |
| `merchant_category` | groceries, electronics, fashion, travel, gaming, restaurant, fuel, pharmacy |
| `payment_method` | card, BLIK, PayPal, bank transfer |
| `user_id` / `merchant_id` | 5,000 customers / 1,000 merchants |

## Power BI dashboard

[`dashboard/RealTime_Fraud_Dashboard.pbix`](dashboard/RealTime_Fraud_Dashboard.pbix) connects to
PostgreSQL and shows:

- **KPI cards:** total transactions, high-risk alerts, medium-risk transactions, average fraud score,
  financial volume blocked (PLN), time since the latest alert, and a "streaming active" indicator
- **Risk level distribution** (donut chart) and **fraud alerts by merchant category**
- **Map** of alerts by transaction country, and average fraud score by country
- **Fraud trend over the last 60 minutes**, minute by minute
- **Fraud reasons breakdown**, which splits the combined reason strings into individual rules
- **Table of the latest high-risk transactions**, with slicers for risk level and merchant category

## Run it

**Requirements:** Docker Desktop, plus Power BI Desktop (Windows) for the dashboard.

```bash
docker compose up -d            # broker, postgres, redis, jupyter
```

Open Jupyter at http://localhost:8999 (token `root`), then open a terminal inside it:

```bash
cd ~/notebooks
psql -h postgres -U frauduser -d frauddb -f schema.sql      # create the tables (password: fraudpass)

python producer.py                                           # terminal 1: start streaming payments

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0-preview2,org.postgresql:postgresql:42.7.3 \
  fraudengine.py                                             # terminal 2: start the fraud engine
```

Check that it's working:

```bash
kafka-console-consumer.sh --bootstrap-server broker:9092 --topic fraud_alerts
psql -h postgres -U frauduser -d frauddb -c "SELECT risk_level, COUNT(*) FROM processed_transactions GROUP BY 1;"
```

**Power BI:** open the `.pbix` file and connect to PostgreSQL at `localhost:5432`, database
`frauddb`. The notebooks (`fraudengine.ipynb`, `database_objects.ipynb`) do the same steps
interactively.

> The credentials in `compose.yaml` (`frauduser` / `fraudpass`, Jupyter token `root`) are
> local-only development defaults. Change them before exposing any port beyond your own machine.

## Project structure

```
.
├── compose.yaml              # Kafka, PostgreSQL, Redis, Jupyter/PySpark
├── Dockerfile                # Jupyter + Spark image with the Kafka CLI and Python clients
├── notebooks/
│   ├── producer.py           # synthetic payment stream → Kafka
│   ├── fraudengine.py        # Spark Structured Streaming scoring engine
│   ├── fraudengine.ipynb     # the same engine, step by step
│   ├── database_objects.ipynb
│   └── schema.sql            # PostgreSQL tables
├── dashboard/RealTime_Fraud_Dashboard.pbix
├── images/risk_simulation.png
└── slides.pdf
```

## Limitations and next steps

- **The rules are hand-tuned.** Without labelled fraud history, precision and recall can't be
  measured. The next step is to train an ML model (for example gradient boosting) on labelled data
  and compare it with the rules.
- **Time zones:** the producer stamps events in UTC, so the night rule uses UTC hours, which are one
  or two hours off from Polish local time.
- **No velocity rule yet:** adding "more than 3 transactions by the same user within 60 seconds"
  with a windowed Spark aggregation would catch card-testing attacks.
- **Alert delivery:** alerts could also go to Slack, email or a case-management tool.

## Team

Trung Nguyen Van · Harsh Sanghai · Thi Van Trang Le · Thi Nhung Tran · Hai Nguyen Quoc
