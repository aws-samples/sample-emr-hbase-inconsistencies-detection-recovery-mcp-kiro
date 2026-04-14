#!/usr/bin/env python3
"""
HBase Paths OpenSearch Injector
Processes HDFS/S3 file paths and injects them into OpenSearch with proper indexing.
This script reads a file containing HBase-related file paths and indexes them into OpenSearch
with metadata extraction and proper search capabilities.

Requirements: 1.1, 1.2, 1.3, 1.4, 1.5

Note: S3 refers to Amazon S3 (Amazon Simple Storage Service).
Note: OpenSearch refers to Amazon OpenSearch Service.
"""

import os
import sys
import json
import boto3
import requests
from datetime import datetime
from typing import List, Dict, Any, Optional, Iterator
from dataclasses import dataclass
from botocore.awsrequest import AWSRequest
from botocore.auth import SigV4Auth
from urllib.parse import urlparse


# Input validation constants
MAX_FILE_SIZE = 10 * 1024 * 1024 * 1024  # 10 GB
MAX_LINES = 10_000_000
BATCH_SIZE = 1000


def validate_input_file(file_path: str) -> None:
    """
    Validate input file size and line count to prevent resource exhaustion.
    
    Args:
        file_path: Path to the file to validate
        
    Raises:
        ValueError: If file is too large or has too many lines
    """
    if not os.path.exists(file_path):
        raise ValueError(f"File not found: {file_path}")
    
    file_size = os.path.getsize(file_path)
    if file_size > MAX_FILE_SIZE:
        raise ValueError(f"File too large: {file_size} bytes (max: {MAX_FILE_SIZE} bytes)")
    
    print(f"Validating file size: {file_size:,} bytes")
    
    # Count lines efficiently
    line_count = 0
    with open(file_path, 'r', encoding='utf-8') as f:
        for _ in f:
            line_count += 1
            if line_count > MAX_LINES:
                raise ValueError(f"Too many lines: >{MAX_LINES} (max: {MAX_LINES})")
    
    print(f"Validated line count: {line_count:,} lines")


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


@dataclass
class HBaseFile:
    """Represents an HBase file with metadata"""
    path: str
    file_type: str
    size: int
    modified_time: str
    region_name: Optional[str] = None
    table_name: Optional[str] = None
    column_family: Optional[str] = None
    store_file_type: Optional[str] = None


class OpenSearchInjector:
    """Handles OpenSearch operations for HBase file paths"""
    
    def __init__(self, endpoint: str):
        self.endpoint = endpoint.rstrip('/')
        self.headers = {'Content-Type': 'application/json'}
        self.session = boto3.Session()
        self.credentials = self.session.get_credentials()
        
        if not self.credentials:
            raise Exception("No AWS credentials found")
        
        self.region = self.session.region_name or os.environ.get('AWS_REGION', 'us-east-1')
    
    def _sign_request(self, method: str, url: str, data: str = None) -> Dict[str, str]:
        """Sign request with AWS SigV4"""
        request = AWSRequest(
            method=method,
            url=url,
            data=data,
            headers=self.headers
        )
        
        SigV4Auth(self.credentials, 'es', self.region).add_auth(request)
        return dict(request.headers)
    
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
    
    def create_index(self, index_name: str):
        """Create OpenSearch index for HBase file paths. Deletes existing index if present."""
        url = f"{self.endpoint}/{index_name}"
        
        print(f"  Attempting to create index: {index_name}")
        print(f"  OpenSearch endpoint: {self.endpoint}")
        print(f"  Full URL: {url}")
        print(f"  AWS Region: {self.region}")
        
        # Check if index exists and delete if it does
        try:
            print(f"  Checking if index exists...")
            headers = self._sign_request('HEAD', url)
            response = requests.head(url, headers=headers, timeout=30)
            response.raise_for_status()
            
            if response.status_code == 200:
                print(f"  Index already exists: {index_name}, deleting...")
                delete_headers = self._sign_request('DELETE', url)
                delete_response = requests.delete(url, headers=delete_headers, timeout=30)
                delete_response.raise_for_status()
                
                if delete_response.status_code not in [200, 404]:
                    print(f"  Delete response status: {delete_response.status_code}")
                    print(f"  Delete response body: {delete_response.text}")
                    raise Exception(f"Failed to delete existing index: {delete_response.text}")
                
                print(f"  Deleted existing index: {index_name}")
            elif response.status_code == 404:
                print(f"  Index does not exist, will create new one")
            else:
                print(f"  HEAD request returned status: {response.status_code}")
        except requests.exceptions.RequestException as e:
            print(f"  Warning during index check: {e}")
            # Continue to try creating the index anyway
        
        # Create index with mapping optimized for HBase path analysis
        index_mapping = {
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": 0,
                "analysis": {
                    "analyzer": {
                        "path_analyzer": {
                            "type": "custom",
                            "tokenizer": "path_hierarchy",
                            "filter": ["lowercase"]
                        },
                        "hbase_analyzer": {
                            "type": "custom",
                            "tokenizer": "keyword",
                            "filter": ["lowercase"]
                        }
                    }
                }
            },
            "mappings": {
                "properties": {
                    "path": {
                        "type": "text",
                        "analyzer": "path_analyzer",
                        "fields": {
                            "keyword": {"type": "keyword"},
                            "raw": {"type": "text", "analyzer": "standard"}
                        }
                    },
                    "file_type": {
                        "type": "keyword",
                        "fields": {
                            "text": {"type": "text", "analyzer": "standard"}
                        }
                    },
                    "size": {"type": "long"},
                    "modified_time": {"type": "date"},
                    "region_name": {
                        "type": "keyword",
                        "fields": {
                            "text": {"type": "text", "analyzer": "hbase_analyzer"}
                        }
                    },
                    "table_name": {
                        "type": "keyword",
                        "fields": {
                            "text": {"type": "text", "analyzer": "hbase_analyzer"}
                        }
                    },
                    "column_family": {
                        "type": "keyword",
                        "fields": {
                            "text": {"type": "text", "analyzer": "hbase_analyzer"}
                        }
                    },
                    "store_file_type": {"type": "keyword"},
                    "timestamp": {"type": "date"},
                    "emr_jobflow_id": {"type": "keyword"},
                    "path_depth": {"type": "integer"},
                    "filename": {
                        "type": "keyword",
                        "fields": {
                            "text": {"type": "text", "analyzer": "standard"}
                        }
                    },
                    "directory": {
                        "type": "text",
                        "analyzer": "path_analyzer",
                        "fields": {
                            "keyword": {"type": "keyword"}
                        }
                    }
                }
            }
        }
        
        data = json.dumps(index_mapping)
        
        print(f"  Creating index with mapping...")
        try:
            headers = self._sign_request('PUT', url, data)
            response = requests.put(url, headers=headers, data=data, timeout=30)
            response.raise_for_status()
            
            print(f"  Create index response status: {response.status_code}")
            
            if response.status_code not in [200, 201]:
                print(f"  Create index response body: {response.text}")
                raise Exception(f"Failed to create index (status {response.status_code}): {response.text}")
            
            print(f"  ✓ Successfully created index: {index_name}")
        except requests.exceptions.RequestException as e:
            print(f"  Request exception during index creation: {type(e).__name__}")
            print(f"  Exception details: {str(e)}")
            if hasattr(e, 'response') and e.response is not None:
                print(f"  Response status code: {e.response.status_code}")
                print(f"  Response body: {e.response.text}")
            raise Exception(f"Failed to create index: {str(e)}")
    
    def bulk_insert(self, index_name: str, files: List[HBaseFile], emr_jobflow_id: str):
        """Bulk insert HBase files into OpenSearch with batch processing"""
        print(f"Processing {len(files)} files in batches of {BATCH_SIZE}...")
        
        total_inserted = 0
        for batch_num, batch in enumerate(process_in_batches(files, BATCH_SIZE), 1):
            print(f"  Processing batch {batch_num} ({len(batch)} files)...")
            
            url = f"{self.endpoint}/{index_name}/_bulk"
            bulk_data = []
            timestamp = datetime.utcnow().isoformat()
            
            for file in batch:
                # Index action
                bulk_data.append(json.dumps({"index": {"_index": index_name}}))
                
                # Extract additional metadata
                path_parts = file.path.split('/')
                filename = path_parts[-1] if path_parts else ""
                directory = '/'.join(path_parts[:-1]) if len(path_parts) > 1 else ""
                path_depth = len([p for p in path_parts if p])
                
                # Document
                doc = {
                    "path": file.path,
                    "file_type": file.file_type,
                    "size": file.size,
                    "modified_time": file.modified_time,
                    "region_name": file.region_name,
                    "table_name": file.table_name,
                    "column_family": file.column_family,
                    "store_file_type": file.store_file_type,
                    "timestamp": timestamp,
                    "emr_jobflow_id": emr_jobflow_id,
                    "path_depth": path_depth,
                    "filename": filename,
                    "directory": directory
                }
                bulk_data.append(json.dumps(doc))
            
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
                raise Exception(f"Failed to bulk insert batch {batch_num}: {response.text}")
            
            result = response.json()
            
            if result.get('errors', False):
                print(f"  Warning: Some items in batch {batch_num} failed to index")
                for item in result['items']:
                    if item['index'].get('error'):
                        print(f"  Error: {item['index']['error']}")
            
            total_inserted += len(batch)
            print(f"  Batch {batch_num} completed ({total_inserted}/{len(files)} total)")
        
        print(f"Successfully inserted {total_inserted} file entries")
        
        # Refresh the index to make documents immediately searchable
        print("Refreshing index to make documents searchable...")
        self.refresh_index(index_name)
        
        return {"inserted": total_inserted, "total": len(files)}


class HBasePathParser:
    """Parser for HBase file paths with enhanced metadata extraction"""
    
    @staticmethod
    def parse_hbase_path(path: str) -> HBaseFile:
        """
        Parse HBase file path and extract metadata.
        
        Enhanced parser that handles various HBase path patterns:
        - /hbase/data/default/table_name/region_id/cf/hfile
        - /hbase/WALs/region_server/wal_file
        - /hbase/oldWALs/wal_file
        - /hbase/.tmp/...
        """
        parts = path.strip().split('/')
        file_type = "unknown"
        region_name = None
        table_name = None
        column_family = None
        store_file_type = None
        
        # Try to identify HBase components from path
        for i, part in enumerate(parts):
            if part == "hbase":
                if i + 1 < len(parts):
                    next_part = parts[i + 1]
                    if next_part == "data":
                        file_type = "hbase_data"
                        # Look for table structure: /hbase/data/default/table_name/region/cf/
                        if i + 3 < len(parts) and parts[i + 2] == "default":
                            table_name = parts[i + 3]
                            if i + 4 < len(parts):
                                region_name = parts[i + 4]
                            if i + 5 < len(parts):
                                column_family = parts[i + 5]
                    elif next_part == "WALs":
                        file_type = "hbase_wal"
                    elif next_part == "oldWALs":
                        file_type = "hbase_old_wal"
                    elif next_part == ".tmp":
                        file_type = "hbase_tmp"
                    elif next_part == "archive":
                        file_type = "hbase_archive"
                    elif next_part == "corrupt":
                        file_type = "hbase_corrupt"
        
        # Additional pattern matching for complex paths
        if not table_name:
            # Look for table patterns in other locations
            for i, part in enumerate(parts):
                if part == "default" and i + 1 < len(parts):
                    potential_table = parts[i + 1]
                    # Basic validation - table names are usually alphanumeric with underscores
                    if potential_table and not potential_table.startswith('.') and len(potential_table) > 0:
                        table_name = potential_table
                        break
        
        # Enhanced region name detection (HBase region names are typically long hex strings)
        if not region_name:
            for part in parts:
                if len(part) >= 32 and '.' in part:
                    # Region names often have format: table_name,start_key,timestamp.encoded_name
                    region_name = part
                    break
                elif len(part) > 20 and all(c in '0123456789abcdef' for c in part[:20]):
                    region_name = part
                    break
        
        # Determine store file type from extension and filename patterns
        filename = parts[-1] if parts else ""
        if filename.endswith('.hfile'):
            store_file_type = "hfile"
        elif filename.endswith('.log'):
            store_file_type = "log"
        elif filename.endswith('.meta'):
            store_file_type = "meta"
        elif filename.endswith('.tmp'):
            store_file_type = "tmp"
        elif filename.endswith('.recovered.edits'):
            store_file_type = "recovered_edits"
        elif 'WAL' in filename or filename.startswith('wal'):
            store_file_type = "wal"
        elif filename == '.regioninfo':
            store_file_type = "regioninfo"
        elif filename == '.tableinfo':
            store_file_type = "tableinfo"
        
        # Estimate file size (would need actual filesystem access for real size)
        estimated_size = len(path) * 100  # Rough estimation
        
        return HBaseFile(
            path=path,
            file_type=file_type,
            size=estimated_size,
            modified_time=datetime.utcnow().isoformat(),
            region_name=region_name,
            table_name=table_name,
            column_family=column_family,
            store_file_type=store_file_type
        )


def main():
    """Main entry point for HBase Paths OpenSearch Injector"""
    if len(sys.argv) < 5 or len(sys.argv) > 6:
        print("Usage: python inject_hbase_paths_to_opensearch.py <paths_file> <index_prefix> <emr_jobflow_id> <opensearch_endpoint> [batch_size]")
        print()
        print("Arguments:")
        print("  paths_file          Path to file containing HBase file paths (one per line)")
        print("  index_prefix        Prefix for OpenSearch index (will create <index_prefix>_<emr_jobflow_id>)")
        print("  emr_jobflow_id      EMR cluster or job flow identifier")
        print("  opensearch_endpoint OpenSearch domain endpoint URL (must use HTTPS)")
        print("  batch_size          Optional: Number of records per batch (default: 1000, min: 10, max: 10000)")
        print()
        print("Example:")
        print("  python inject_hbase_paths_to_opensearch.py paths.txt hbase-paths j-1234567890 https://search-domain.us-east-1.es.amazonaws.com")
        print("  python inject_hbase_paths_to_opensearch.py paths.txt hbase-paths j-1234567890 https://search-domain.us-east-1.es.amazonaws.com 500")
        print("  This will create index: hbase-paths_j-1234567890")
        sys.exit(1)
    
    paths_file = sys.argv[1]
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
    
    # Construct full index name: <index_prefix>_<emr_jobflow_id> and convert to lowercase
    index_name = f"{index_prefix}_{emr_jobflow_id}".lower()
    
    print(f"HBase Paths OpenSearch Injector")
    print(f"================================")
    print(f"Paths file: {paths_file}")
    print(f"Index name: {index_name}")
    print(f"EMR Job Flow ID: {emr_jobflow_id}")
    print(f"OpenSearch endpoint: {opensearch_endpoint}")
    print()
    
    # Validate inputs
    if not os.path.exists(paths_file):
        print(f"Error: Paths file not found: {paths_file}")
        sys.exit(1)
    
    if not opensearch_endpoint.startswith('https://'):
        print("Error: OpenSearch endpoint must use HTTPS")
        sys.exit(1)
    
    # Validate input file
    print("Step 1: Validating input file...")
    try:
        validate_input_file(paths_file)
        print("✓ Input file validation passed")
    except ValueError as e:
        print(f"✗ Input validation failed: {e}")
        sys.exit(1)
    
    # Read paths from file
    print("Step 2: Reading paths from file...")
    try:
        with open(paths_file, 'r', encoding='utf-8') as f:
            paths = [line.strip() for line in f if line.strip() and not line.startswith('#')]
    except Exception as e:
        print(f"Error reading paths file: {e}")
        sys.exit(1)
    
    print(f"✓ Read {len(paths)} paths from file")
    
    if len(paths) == 0:
        print("Warning: No paths found in file")
        sys.exit(1)
    
    # Parse paths into HBase files
    print("Step 3: Parsing HBase file paths...")
    parser = HBasePathParser()
    hbase_files = []
    parse_errors = 0
    
    for i, path in enumerate(paths):
        try:
            hbase_file = parser.parse_hbase_path(path)
            hbase_files.append(hbase_file)
            if (i + 1) % 1000 == 0:
                print(f"  Processed {i + 1}/{len(paths)} paths...")
        except Exception as e:
            parse_errors += 1
            print(f"Warning: Failed to parse path {path}: {e}")
    
    print(f"✓ Parsed {len(hbase_files)} HBase files")
    if parse_errors > 0:
        print(f"⚠ {parse_errors} paths failed to parse")
    
    if len(hbase_files) == 0:
        print("Error: No valid HBase files found")
        sys.exit(1)
    
    # Analyze parsed files
    file_types = {}
    table_names = set()
    store_file_types = {}
    
    for file in hbase_files:
        file_types[file.file_type] = file_types.get(file.file_type, 0) + 1
        if file.table_name:
            table_names.add(file.table_name)
        if file.store_file_type:
            store_file_types[file.store_file_type] = store_file_types.get(file.store_file_type, 0) + 1
    
    print(f"  File types found: {dict(file_types)}")
    print(f"  Tables found: {len(table_names)} ({', '.join(sorted(list(table_names))[:5])}{'...' if len(table_names) > 5 else ''})")
    print(f"  Store file types: {dict(store_file_types)}")
    
    # Inject into OpenSearch
    print("Step 4: Creating OpenSearch index...")
    try:
        injector = OpenSearchInjector(opensearch_endpoint)
        injector.create_index(index_name)
        print(f"✓ Index created: {index_name}")
    except Exception as e:
        print(f"✗ Error creating index: {e}")
        print(f"  Exception type: {type(e).__name__}")
        import traceback
        print(f"  Traceback:")
        traceback.print_exc()
        sys.exit(1)
    
    print("Step 5: Injecting data into OpenSearch...")
    try:
        result = injector.bulk_insert(index_name, hbase_files, emr_jobflow_id)
        print(f"✓ Successfully injected {len(hbase_files)} file entries")
    except Exception as e:
        print(f"Error injecting data: {e}")
        sys.exit(1)
    
    print()
    print("🎉 HBase paths injection completed successfully!")
    print(f"   Index: {index_name}")
    print(f"   Documents: {len(hbase_files)}")
    print(f"   Tables: {len(table_names)}")
    print(f"   File types: {len(file_types)}")


if __name__ == "__main__":
    main()
