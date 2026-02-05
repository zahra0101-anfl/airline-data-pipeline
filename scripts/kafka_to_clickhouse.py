"""
Script 1: Kafka to ClickHouse Consumer
Continuously reads airline delay data from Kafka and inserts into ClickHouse
Run on the machine that has network access to Kafka and ClickHouse
"""

import os
import json
import time
from datetime import datetime
from typing import Dict, List
from confluent_kafka import Consumer, KafkaError
import clickhouse_connect
from loguru import logger
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configuration
KAFKA_HOST = os.getenv('KAFKA_HOST', 'localhost')
KAFKA_PORT = os.getenv('KAFKA_PORT', '9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'airline-delays')
CONSUMER_GROUP_ID = os.getenv('CONSUMER_GROUP_ID', 'airline-consumer-group')

CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_HTTP_PORT', '8123'))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD', '')
CLICKHOUSE_DATABASE = os.getenv('CLICKHOUSE_DATABASE', 'airline_data')

BATCH_SIZE = int(os.getenv('BATCH_SIZE', '500'))

# Setup logging
os.makedirs("logs", exist_ok=True)
logger.add("logs/kafka_to_clickhouse.log", rotation="100 MB", retention="10 days")


UINT8_MAX = 2**8 - 1
UINT16_MAX = 2**16 - 1
UINT32_MAX = 2**32 - 1


class KafkaToClickHouseConsumer:
    """Consumes messages from Kafka and writes to ClickHouse"""

    def __init__(self):
        self.consumer = None
        self.clickhouse_client = None
        self.batch = []
        self.total_processed = 0
        self.initialize_connections()

    def initialize_connections(self):
        """Initialize Kafka consumer and ClickHouse client"""
        # Kafka Consumer (using confluent-kafka)
        conf = {
            'bootstrap.servers': f"{KAFKA_HOST}:{KAFKA_PORT}",
            'group.id': CONSUMER_GROUP_ID,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'session.timeout.ms': 60000,
        }
        
        self.consumer = Consumer(conf)
        self.consumer.subscribe([KAFKA_TOPIC])

        logger.info(
            f"Kafka consumer initialized (confluent-kafka): {KAFKA_HOST}:{KAFKA_PORT}, topic: {KAFKA_TOPIC}"
        )

        # ClickHouse Client
        self.clickhouse_client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE
        )
        logger.info(f"ClickHouse client initialized: {CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}")

    def process_message(self, message_value: str) -> Dict:
        """Parse and transform Kafka message"""
        try:
            parsed = json.loads(message_value)
            
            # Si le message est un tableau (format NiFi Pretty Print JSON)
            if isinstance(parsed, list):
                if len(parsed) == 0:
                    logger.warning("Received empty array, skipping")
                    return None
                
                # Reconstruire l'objet JSON à partir du format NiFi
                data = {}
                for item in parsed:
                    if isinstance(item, dict):
                        # Le format est [{"{": "\"key\" : value"}, ...]
                        for key_str, value_str in item.items():
                            if key_str.strip() in ['{', '}']:
                                # Parser la chaîne "key" : value
                                if value_str and ':' in value_str:
                                    parts = value_str.split(':', 1)
                                    key = parts[0].strip().strip('"').strip()
                                    value = parts[1].strip().strip('"').strip()
                                    if key:
                                        data[key] = value
                
                if not data:
                    logger.warning(f"Could not parse array format: {parsed}")
                    return None
            else:
                data = parsed
            
            # Helper function to safely convert to int
            def safe_int(value, default=0):
                if value == '' or value is None:
                    return default
                try:
                    return int(float(value))
                except (ValueError, TypeError):
                    return default

            def safe_uint(value, max_value: int, default: int = 0) -> int:
                v = safe_int(value, default=default)
                if v < 0:
                    return 0
                if v > max_value:
                    return max_value
                return v
            
            # Helper function to safely convert to float
            def safe_float(value, default=0.0):
                if value == '' or value is None:
                    return default
                try:
                    v = float(value)
                    return v if v >= 0 else 0.0
                except (ValueError, TypeError):
                    return default
            
            # Transform data for ClickHouse
            processed = {
                'id': str(data.get('id', abs(hash(f"{data.get('year','')}{data.get('month','')}{data.get('carrier','')}{data.get('airport','')}")))),  # Use JSON id or fallback to hash
                'year': safe_uint(data.get('year', 0), UINT16_MAX),
                'month': safe_uint(data.get('month', 0), UINT8_MAX),
                'carrier': str(data.get('carrier', '')),
                'carrier_name': str(data.get('carrier_name', '')),
                'airport': str(data.get('airport', '')),
                'airport_name': str(data.get('airport_name', '')),
                'arr_flights': safe_uint(data.get('arr_flights', 0), UINT32_MAX),
                'arr_del15': safe_uint(data.get('arr_del15', 0), UINT32_MAX),
                'carrier_ct': safe_float(data.get('carrier_ct', 0.0)),
                'weather_ct': safe_float(data.get('weather_ct', 0.0)),
                'nas_ct': safe_float(data.get('nas_ct', 0.0)),
                'security_ct': safe_float(data.get('security_ct', 0.0)),
                'late_aircraft_ct': safe_float(data.get('late_aircraft_ct', 0.0)),
                'arr_cancelled': safe_uint(data.get('arr_cancelled', 0), UINT32_MAX),
                'arr_diverted': safe_uint(data.get('arr_diverted', 0), UINT32_MAX),
                'arr_delay': safe_uint(data.get('arr_delay', 0), UINT32_MAX),
                'carrier_delay': safe_uint(data.get('carrier_delay', 0), UINT32_MAX),
                'weather_delay': safe_uint(data.get('weather_delay', 0), UINT32_MAX),
                'nas_delay': safe_uint(data.get('nas_delay', 0), UINT32_MAX),
                'security_delay': safe_uint(data.get('security_delay', 0), UINT32_MAX),
                'late_aircraft_delay': safe_uint(data.get('late_aircraft_delay', 0), UINT32_MAX),
            }
            
            return processed
        except Exception as e:
            logger.error(f"Error processing message: {e}, message: {message_value[:500]}")
            return None

    def insert_batch(self):
        """Insert batch of records into ClickHouse"""
        if not self.batch:
            return

        try:
            # Prepare data for insertion
            columns = list(self.batch[0].keys())
            data = [[record[col] for col in columns] for record in self.batch]

            # Insert into ClickHouse
            self.clickhouse_client.insert(
                'flights',
                data,
                column_names=columns
            )

            logger.info(f"Inserted {len(self.batch)} records into ClickHouse")
            self.total_processed += len(self.batch)
            self.batch = []

        except Exception as e:
            logger.error(f"Error inserting batch: {e}")
            raise

    def run(self):
        """Main consumer loop"""
        logger.info("Starting Kafka to ClickHouse consumer...")
        
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        break

                try:
                    # Process message
                    message_value = msg.value().decode("utf-8")
                except Exception as e:
                    logger.error(f"Error decoding message value: {e}")
                    continue

                processed_data = self.process_message(message_value)

                if processed_data:
                    self.batch.append(processed_data)

                # Insert batch when size reached
                if len(self.batch) >= BATCH_SIZE:
                    self.insert_batch()
                    # Manual commit after successful batch insert
                    try:
                        self.consumer.commit(asynchronous=False)
                    except Exception as e:
                        logger.error(f"Error committing Kafka offsets: {e}")
                    logger.info(f"Total records processed: {self.total_processed}")

        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
        finally:
            # Insert remaining records
            if self.batch:
                self.insert_batch()
                try:
                    self.consumer.commit(asynchronous=False)
                except Exception as e:
                    logger.error(f"Error committing final offsets: {e}")
            
            self.consumer.close()
            logger.info(f"Consumer stopped. Total records processed: {self.total_processed}")


if __name__ == "__main__":
    consumer = KafkaToClickHouseConsumer()
    consumer.run()
