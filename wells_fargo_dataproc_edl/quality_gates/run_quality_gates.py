import os
import json
import shutil
import pandas as pd
import great_expectations as ge

class DataQualityGate:
    def __init__(self, landing_zone_dir):
        self.landing_zone_dir = landing_zone_dir
        self.raw_json_dir = os.path.join(landing_zone_dir, "raw", "json")
        self.raw_csv_dir = os.path.join(landing_zone_dir, "raw", "csv")
        
        self.processing_dir = os.path.join(landing_zone_dir, "processing")
        self.dlq_dir = os.path.join(landing_zone_dir, "dead-letter-queue")
        
        os.makedirs(self.processing_dir, exist_ok=True)
        os.makedirs(self.dlq_dir, exist_ok=True)

    def validate_and_route_file(self, filepath, is_csv=True):
        filename = os.path.basename(filepath)
        print(f"Validating {filename}...")
        
        try:
            if is_csv:
                df = pd.read_csv(filepath)
            else:
                # For JSON, we flatten the structure to validate it easily
                records = []
                with open(filepath, 'r') as f:
                    for line in f:
                        payload = json.loads(line)
                        flat_record = {
                            "transaction_id": payload.get("transaction_payload", {}).get("core_details", {}).get("transaction_id"),
                            "account_number": payload.get("transaction_payload", {}).get("customer_info", {}).get("account_number"),
                            "amount": payload.get("transaction_payload", {}).get("core_details", {}).get("amount"),
                            "transaction_type": payload.get("transaction_payload", {}).get("core_details", {}).get("transaction_type")
                        }
                        records.append(flat_record)
                df = pd.DataFrame(records)

            # Convert to GE PandasDataset and define expectations inline
            ge_df = ge.from_pandas(df)
            ge_df.expect_column_values_to_not_be_null("transaction_id")
            ge_df.expect_column_values_to_not_be_null("account_number")
            ge_df.expect_column_values_to_be_between("amount", min_value=0.0)
            ge_df.expect_column_values_to_be_in_set("transaction_type", value_set=["CREDIT", "DEBIT", "TRANSFER"])
            
            # Run validation
            results = ge_df.validate()
            
            if results["success"]:
                print(f"Validation Passed: Moving {filename} to /processing")
                dest_path = os.path.join(self.processing_dir, filename)
            else:
                print(f"Validation Failed: Moving {filename} to /dead-letter-queue")
                dest_path = os.path.join(self.dlq_dir, filename)
                
                # Log the failure reasons
                fail_log = os.path.join(self.dlq_dir, f"{filename}.error_log.json")
                with open(fail_log, 'w') as log_f:
                    json.dump(results.to_json_dict(), log_f, indent=2)

            shutil.move(filepath, dest_path)
            
        except Exception as e:
            print(f"Critical Error processing {filename}: {str(e)}. Routing to DLQ.")
            dest_path = os.path.join(self.dlq_dir, filename)
            shutil.move(filepath, dest_path)

    def process_all_files(self):
        # Process CSVs
        if os.path.exists(self.raw_csv_dir):
            for filename in os.listdir(self.raw_csv_dir):
                if filename.endswith(".csv"):
                    self.validate_and_route_file(os.path.join(self.raw_csv_dir, filename), is_csv=True)
                    
        # Process JSONs
        if os.path.exists(self.raw_json_dir):
            for filename in os.listdir(self.raw_json_dir):
                if filename.endswith(".json"):
                    self.validate_and_route_file(os.path.join(self.raw_json_dir, filename), is_csv=False)

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--landing_zone", type=str, default="../landing_zone", help="Path to the simulated GCS landing zone")
    args = parser.parse_args()
    
    print("Starting Data Quality Gates (Great Expectations)...")
    gate = DataQualityGate(landing_zone_dir=args.landing_zone)
    gate.process_all_files()
    print("Quality Gates execution complete.")
