import os
import json
import csv
import random
import uuid
from datetime import datetime, timedelta
from faker import Faker
import pytz
import argparse

# Initialize Faker and Timezone
fake = Faker()
ist_tz = pytz.timezone('Asia/Kolkata')

class TransactionGenerator:
    def __init__(self, output_dir):
        self.output_dir = output_dir
        self.json_dir = os.path.join(output_dir, "raw", "json")
        self.csv_dir = os.path.join(output_dir, "raw", "csv")
        
        # Ensure directories exist
        os.makedirs(self.json_dir, exist_ok=True)
        os.makedirs(self.csv_dir, exist_ok=True)
        
        # Cache for generating duplicates
        self.recent_transaction_ids = []

    def get_current_ist(self):
        return datetime.now(ist_tz)

    def generate_transaction(self, is_csv=False):
        # 1. Generate Base Data
        is_duplicate = random.random() < 0.05 and len(self.recent_transaction_ids) > 0 # 5% chance of duplicate
        
        if is_duplicate:
            transaction_id = random.choice(self.recent_transaction_ids)
        else:
            transaction_id = str(uuid.uuid4())
            self.recent_transaction_ids.append(transaction_id)
            if len(self.recent_transaction_ids) > 1000:
                self.recent_transaction_ids.pop(0)

        # 2. Late-Arriving Data Edge Case (10% chance to be 3-7 days late)
        if random.random() < 0.10:
            days_late = random.randint(3, 7)
            timestamp = self.get_current_ist() - timedelta(days=days_late)
        else:
            timestamp = self.get_current_ist() - timedelta(minutes=random.randint(1, 60))

        # 3. Malformed Data Edge Cases
        # Negative amount (2% chance)
        amount = round(random.uniform(10.0, 5000.0), 2)
        if random.random() < 0.02:
            amount = -amount
            
        # Missing account number (1% chance)
        account_number = fake.bban()
        if random.random() < 0.01:
            account_number = None

        # Build payload
        if is_csv:
            # Flattened structure for CSV
            return {
                "transaction_id": transaction_id,
                "timestamp_ist": timestamp.isoformat(),
                "account_number": account_number,
                "customer_name": fake.name(),
                "customer_ssn": fake.ssn(),
                "amount": amount,
                "currency": "INR",
                "transaction_type": random.choice(["CREDIT", "DEBIT", "TRANSFER"]),
                "merchant_category": random.choice(["RETAIL", "FOOD", "UTILITIES", "TRAVEL", "NONE"]),
                "device_id": fake.mac_address(),
                "ip_address": fake.ipv4()
            }
        else:
            # Deeply nested structure for JSON
            return {
                "event_metadata": {
                    "event_id": str(uuid.uuid4()),
                    "ingestion_timestamp_ist": self.get_current_ist().isoformat(),
                    "source_system": "MOBILE_APP"
                },
                "transaction_payload": {
                    "core_details": {
                        "transaction_id": transaction_id,
                        "timestamp_ist": timestamp.isoformat(),
                        "amount": amount,
                        "currency": "INR",
                        "transaction_type": random.choice(["CREDIT", "DEBIT", "TRANSFER"])
                    },
                    "customer_info": {
                        "account_number": account_number,
                        "personal_details": {
                            "name": fake.name(),
                            "ssn": fake.ssn()
                        }
                    },
                    "merchant_info": {
                        "category": random.choice(["RETAIL", "FOOD", "UTILITIES", "TRAVEL", "NONE"]),
                        "merchant_name": fake.company()
                    },
                    "technical_details": {
                        "device": {
                            "device_id": fake.mac_address(),
                            "os": random.choice(["iOS", "Android", "Web"]),
                            "ip_address": fake.ipv4()
                        }
                    }
                }
            }

    def generate_json_batch(self, batch_id, num_records):
        filepath = os.path.join(self.json_dir, f"batch_{batch_id}.json")
        with open(filepath, 'w') as f:
            for _ in range(num_records):
                record = self.generate_transaction(is_csv=False)
                f.write(json.dumps(record) + "\n")
        print(f"Generated JSON batch {batch_id} with {num_records} records.")

    def generate_csv_batch(self, batch_id, num_records):
        filepath = os.path.join(self.csv_dir, f"batch_{batch_id}.csv")
        fieldnames = ["transaction_id", "timestamp_ist", "account_number", "customer_name", 
                      "customer_ssn", "amount", "currency", "transaction_type", 
                      "merchant_category", "device_id", "ip_address"]
        
        with open(filepath, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for _ in range(num_records):
                record = self.generate_transaction(is_csv=True)
                writer.writerow(record)
        print(f"Generated CSV batch {batch_id} with {num_records} records.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate synthetic banking data.")
    parser.add_argument("--output_dir", type=str, default="../landing_zone", help="Output directory for generated files.")
    parser.add_argument("--num_batches", type=int, default=5, help="Number of files to generate per type.")
    parser.add_argument("--records_per_batch", type=int, default=5000, help="Number of records per file.")
    
    args = parser.parse_args()
    
    generator = TransactionGenerator(output_dir=args.output_dir)
    
    print(f"Starting data generation in {args.output_dir}...")
    for i in range(args.num_batches):
        generator.generate_json_batch(i, args.records_per_batch)
        generator.generate_csv_batch(i, args.records_per_batch)
        
    print("Data generation complete.")
