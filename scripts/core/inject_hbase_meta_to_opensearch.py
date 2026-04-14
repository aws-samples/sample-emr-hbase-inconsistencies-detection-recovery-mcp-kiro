import json
import sys
import requests
import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from typing import List, Any, Iterator

# Input validation constants
MAX_FILE_SIZE = 10 * 1024 * 1024 * 1024  # 10 GB
BATCH_SIZE = 1000


def validate_input_file(file_path: str) -> None:
    """
    Validate input file size to prevent resource exhaustion.
    
    Args:
        file_path: Path to the file to validate
        
    Raises:
        ValueError: If file is too large
    """
    import os
    if not os.path.exists(file_path):
        raise ValueError(f"File not found: {file_path}")
    
    file_size = os.path.getsize(file_path)
    if file_size > MAX_FILE_SIZE:
        raise ValueError(f"File too large: {file_size} bytes (max: {MAX_FILE_SIZE} bytes)")
    
    print(f"Validated file size: {file_size:,} bytes")


def process_in_batches(items: List[Any], batch_size: int = BATCH_SIZE) -> Iterator[List[Any]]:
    """
    Process items in batches for efficient bulk indexing.
    
    Args:
        items: List of items to process
        batch_size: Number of items per batch
        
    Yields:
        Batches of items
    """
    for i in range(0, len(items), batch_size):
        batch = items[i:i + batch_size]
        yield batch

class OpenSearchInjector:
    def __init__(self, endpoint):
        self.endpoint = endpoint
        self.headers = {'Content-Type': 'application/json'}
        self.session = boto3.Session()
        self.credentials = self.session.get_credentials()
        self.region = self.session.region_name or 'us-east-1'

    def get_index_settings(self):
        """Return the index settings and mappings"""
        return {
            "settings": {
                "index": {
                    "number_of_shards": 1,
                    "number_of_replicas": 1
                }
            },
            "mappings": {
                "properties": {
                    "row_key": {
                        "type": "keyword"
                    },
                    "columns": {
                        "type": "nested",
                        "properties": {
                            "column": {
                                "type": "keyword"
                            },
                            "timestamp": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "value": {
                                "type": "text",
                                "fields": {
                                    "raw": {
                                        "type": "keyword"
                                    }
                                }
                            },
                            "value_object": {
                                "type": "object",
                                "enabled": True
                            }
                        }
                    },
                    "timestamps": {
                        "properties": {
                            "table_state": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "region_info": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "seqnum_during_open": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "server": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "server_start_code": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "sn": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            },
                            "state": {
                                "type": "date",
                                "format": "strict_date_time||epoch_millis||yyyy-MM-dd'T'HH:mm:ss.SSS"
                            }
                        }
                    }
                }
            }
        }

    def _sign_request(self, method, url, data=None):
        """Sign request with AWS SigV4"""
        request = AWSRequest(method=method, url=url, data=data, headers=self.headers)
        SigV4Auth(self.credentials, 'es', self.region).add_auth(request)
        return dict(request.headers)

    def create_index(self, index_name):
        """Create the index. Deletes existing index if present."""
        url = f"{self.endpoint}/{index_name}"
        settings = self.get_index_settings()

        print(f"  Attempting to create index: {index_name}")
        print(f"  OpenSearch endpoint: {self.endpoint}")
        print(f"  Full URL: {url}")
        print(f"  AWS Region: {self.region}")

        # Check if index exists
        try:
            print(f"  Checking if index exists...")
            headers = self._sign_request('HEAD', url)
            response = requests.head(url, headers=headers, timeout=30)
            
            # For HEAD requests, 404 is expected when index doesn't exist
            # Only raise for other error codes
            if response.status_code not in [200, 404]:
                response.raise_for_status()

            print(f"  HEAD request status: {response.status_code}")
            
            # Validate response - only 200 and 404 are expected for HEAD
            if response.status_code not in [200, 404]:
                print(f"  Unexpected HEAD response status: {response.status_code}")
                if hasattr(response, 'text'):
                    print(f"  Response body: {response.text}")
                response.raise_for_status()  # This will raise HTTPError for 4xx/5xx
                raise Exception(f"Unexpected response when checking index existence: {response.status_code}")
            
            if response.status_code == 404:
                # Index does not exist, create new one
                print(f"  Index does not exist, creating new one...")
                data = json.dumps(settings)
                
                headers = self._sign_request('PUT', url, data)
                response = requests.put(url, headers=headers, data=data, timeout=30)
                response.raise_for_status()

                print(f"  Create index response status: {response.status_code}")
                
                if response.status_code not in [200, 201]:
                    print(f"  Create index response body: {response.text}")
                    raise Exception(f"Failed to create index (status {response.status_code}): {response.text}")
                
                print(f"  ✓ Successfully created index: {index_name}")
                
            elif response.status_code == 200:
                # Index exists, delete and recreate
                print(f"  Index already exists: {index_name}, deleting...")
                headers = self._sign_request('DELETE', url)
                delete_response = requests.delete(url, headers=headers, timeout=30)
                
                # Don't raise on 404 for delete - it means already deleted
                # Only raise for other error codes
                if delete_response.status_code not in [200, 404]:
                    delete_response.raise_for_status()
                
                if delete_response.status_code not in [200, 404]:
                    print(f"  Delete response body: {delete_response.text}")
                    raise Exception(f"Failed to delete existing index (status {delete_response.status_code}): {delete_response.text}")
                
                print(f"  Deleted existing index: {index_name}")

                # Recreate index with new mapping
                data = json.dumps(settings)
                
                print(f"  Recreating index with new mapping...")
                headers = self._sign_request('PUT', url, data)
                response = requests.put(url, headers=headers, data=data, timeout=30)
                response.raise_for_status()

                print(f"  Recreate index response status: {response.status_code}")
                
                if response.status_code not in [200, 201]:
                    print(f"  Recreate index response body: {response.text}")
                    raise Exception(f"Failed to recreate index (status {response.status_code}): {response.text}")
                
                print(f"  ✓ Successfully recreated index: {index_name}")
                
        except requests.exceptions.HTTPError as e:
            # Handle HTTP errors specifically
            if hasattr(e, 'response') and e.response is not None:
                status_code = e.response.status_code
                
                # 404 on HEAD is expected when index doesn't exist - try to create it
                if status_code == 404 and e.request.method == 'HEAD':
                    print(f"  Index does not exist (404 on HEAD), creating new one...")
                    data = json.dumps(settings)
                    
                    headers = self._sign_request('PUT', url, data)
                    response = requests.put(url, headers=headers, data=data, timeout=30)
                    response.raise_for_status()
                    
                    if response.status_code not in [200, 201]:
                        print(f"  Create index response body: {response.text}")
                        raise Exception(f"Failed to create index (status {response.status_code}): {response.text}")
                    
                    print(f"  ✓ Successfully created index: {index_name}")
                else:
                    # Other HTTP errors
                    print(f"  HTTP error during index operation: {status_code}")
                    print(f"  Response body: {e.response.text}")
                    raise Exception(f"HTTP {status_code} error: {e.response.text}")
            else:
                raise Exception(f"HTTP error without response: {str(e)}")
                
        except requests.exceptions.RequestException as e:
            # Handle other request exceptions
            print(f"  Request exception during index creation: {type(e).__name__}")
            print(f"  Exception details: {str(e)}")
            if hasattr(e, 'response') and e.response is not None:
                print(f"  Response status code: {e.response.status_code}")
                print(f"  Response body: {e.response.text}")
            raise Exception(f"Failed to create index: {str(e)}")

    def get_field_name(self, column_name):
        """Convert column name to field name"""
        if column_name == "table:state":
            return "table_state"
        elif column_name == "info:regioninfo":
            return "region_info"
        elif column_name == "info:seqnumDuringOpen":
            return "seqnum_during_open"
        elif column_name == "info:server":
            return "server"
        elif column_name == "info:serverstartcode":
            return "server_start_code"
        elif column_name == "info:sn":
            return "sn"
        elif column_name == "info:state":
            return "state"
        return column_name.replace(":", "_")

    def refresh_index(self, index_name: str) -> bool:
        """
        Refresh an index to make all recent changes immediately searchable.
        
        Args:
            index_name: Name of the index to refresh
            
        Returns:
            True if refresh was successful, False otherwise
        """
        try:
            url = f"{self.endpoint}/{index_name}/_refresh"
            headers = self._sign_request('POST', url)
            response = requests.post(url, headers=headers, timeout=30)

            response.raise_for_status()
            
            if response.status_code == 200:
                return True
            else:
                print(f"Warning: Index refresh returned status {response.status_code}")
                return False
        except Exception as e:
            print(f"Warning: Error during index refresh: {str(e)}")
            return False
    
    def inject_data(self, index_name, data):
        """Inject data into OpenSearch with batch processing"""
        print(f"Processing {len(data)} records in batches of {BATCH_SIZE}...")
        
        total_successful = 0
        total_failed = 0
        
        for batch_num, batch in enumerate(process_in_batches(data, BATCH_SIZE), 1):
            print(f"  Processing batch {batch_num} ({len(batch)} records)...")
            
            # Bulk indexing URL
            url = f"{self.endpoint}/{index_name}/_bulk"

            bulk_data = []
            for record in batch:
                # Add index action
                bulk_data.append(json.dumps({"index": {"_index": index_name}}))

                # Handle the record data
                processed_record = {
                    "row_key": record["row_key"],
                    "columns": [],
                    "timestamps": {}
                }

                for column in record["columns"]:
                    processed_column = {
                        "column": column["column"],
                        "timestamp": column["timestamp"],
                    }

                    # Add timestamp to timestamps object
                    field_name = self.get_field_name(column["column"])
                    processed_record["timestamps"][field_name] = column["timestamp"]

                    # Handle different value types
                    value = column["value"]
                    if isinstance(value, dict):
                        processed_column["value"] = json.dumps(value)  # Store dict as string in value field
                        processed_column["value_object"] = value      # Store dict in value_object field
                    else:
                        processed_column["value"] = value            # Store as string in value field
                        processed_column["value_object"] = None      # No object value

                    processed_record["columns"].append(processed_column)

                # Add processed record
                bulk_data.append(json.dumps(processed_record))

            # Join with newlines and add final newline
            bulk_body = "\n".join(bulk_data) + "\n"

            # Temporarily change Content-Type for bulk request, then sign
            original_content_type = self.headers['Content-Type']
            self.headers['Content-Type'] = 'application/x-ndjson'
            headers = self._sign_request('POST', url, bulk_body)
            self.headers['Content-Type'] = original_content_type  # Restore original
            
            response = requests.post(url, data=bulk_body, headers=headers, timeout=30)
            response.raise_for_status()

            if response.status_code not in [200, 201]:
                raise Exception(f"Failed to index batch {batch_num}: {response.text}")

            result = response.json()
            if result.get('errors', False):
                print(f"  Warning: Some items in batch {batch_num} failed to index")
                for item in result['items']:
                    if item['index'].get('error'):
                        print(f"  Error: {item['index']['error']}")
                        total_failed += 1
                    else:
                        total_successful += 1
            else:
                total_successful += len(batch)
            
            print(f"  Batch {batch_num} completed ({total_successful} successful, {total_failed} failed)")
        
        # Refresh the index to make documents immediately searchable
        print("Refreshing index to make documents searchable...")
        self.refresh_index(index_name)

        return {"successful": total_successful, "failed": total_failed}

def main():
    # Check arguments
    if len(sys.argv) < 5 or len(sys.argv) > 6:
        print("Usage: python inject_hbase_meta_to_opensearch.py <json_file> <index_prefix> <emr_jobflow_id> <opensearch_endpoint> [batch_size]")
        print("Example: python inject_hbase_meta_to_opensearch.py example.json hbase_meta j-2AXXXXXXGAPLF https://opensearch-endpoint:443")
        print("Example: python inject_hbase_meta_to_opensearch.py example.json hbase_meta j-2AXXXXXXGAPLF https://opensearch-endpoint:443 500")
        print()
        print("Arguments:")
        print("  batch_size          Optional: Number of records per batch (default: 1000, min: 10, max: 10000)")
        sys.exit(1)

    json_file = sys.argv[1]
    index_prefix = sys.argv[2]
    emr_jobflow_id = sys.argv[3]
    opensearch_endpoint = sys.argv[4]
    
    # Parse optional batch_size parameter
    global BATCH_SIZE
    if len(sys.argv) == 6:
        try:
            batch_size = int(sys.argv[5])
            if batch_size < 10 or batch_size > 10000:
                print("Error: batch_size must be between 10 and 10000")
                sys.exit(1)
            BATCH_SIZE = batch_size
        except ValueError:
            print("Error: batch_size must be a valid integer")
            sys.exit(1)
    index_prefix = sys.argv[2]
    emr_jobflow_id = sys.argv[3]
    opensearch_endpoint = sys.argv[4]

    # Construct index name
    index_name = f"{index_prefix}_{emr_jobflow_id}".lower()

    try:
        # Read and parse JSON file
        print(f"\nValidating input file...")
        validate_input_file(json_file)
        
        print(f"Reading data from {json_file}")
        with open(json_file, 'r', encoding='utf-8') as f:
            try:
                data = json.load(f)
            except json.JSONDecodeError as e:
                print(f"Error: Invalid JSON in {json_file}")
                print(f"Details: {str(e)}")
                sys.exit(1)

        print(f"Found {len(data)} records to index")

        # Initialize OpenSearch injector
        injector = OpenSearchInjector(opensearch_endpoint)

        # Create/Recreate index
        print(f"\nChecking/Creating index: {index_name}")
        try:
            injector.create_index(index_name)
        except Exception as e:
            print(f"✗ Error creating index: {e}")
            print(f"  Exception type: {type(e).__name__}")
            import traceback
            print(f"  Traceback:")
            traceback.print_exc()
            sys.exit(1)

        # Inject data
        print("\nInjecting data into OpenSearch...")
        try:
            result = injector.inject_data(index_name, data)
        except Exception as e:
            print(f"✗ Error injecting data: {e}")
            print(f"  Exception type: {type(e).__name__}")
            import traceback
            print(f"  Traceback:")
            traceback.print_exc()
            sys.exit(1)

        # Print summary
        print(f"\nIndexing completed:")
        print(f"Successfully indexed: {result['successful']} documents")
        print(f"Failed to index: {result['failed']} documents")

    except FileNotFoundError:
        print(f"Error: File {json_file} not found")
        sys.exit(1)
    except requests.exceptions.RequestException as e:
        print(f"Error connecting to OpenSearch: {str(e)}")
        sys.exit(1)
    except Exception as e:
        print(f"Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()
