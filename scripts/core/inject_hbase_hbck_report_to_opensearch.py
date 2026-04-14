#!/usr/bin/env python3
"""
HBase HBCK Report OpenSearch Injector
Parses HBase HBCK consistency check reports and injects them into OpenSearch with vector embeddings.

Note: OpenSearch refers to Amazon OpenSearch Service.
"""

import json
import re
import gzip
from dataclasses import dataclass, asdict
from datetime import datetime
from typing import List, Dict, Optional, Tuple
import boto3
from sentence_transformers import SentenceTransformer
from opensearchpy import OpenSearch, RequestsHttpConnection, AWSV4SignerAuth


@dataclass
class HBCKClusterSummary:
    """Cluster-level summary information"""
    version: str
    live_region_servers: int
    dead_region_servers: int
    master: str
    backup_masters: int
    average_load: float
    number_of_requests: int
    number_of_regions: int
    regions_in_transition: int


@dataclass
class HBCKRegionInfo:
    """Individual region information"""
    table_name: str
    start_key: str
    end_key: str
    region_id: str
    encoded_name: str
    region_server: str


@dataclass
class HBCKError:
    """Error or inconsistency found by HBCK"""
    error_type: str
    description: str
    table_name: Optional[str]
    region_info: Optional[Dict]
    severity: str


@dataclass
class HBCKTableSummary:
    """Per-table summary information"""
    table_name: str
    status: str
    number_of_regions: int
    deployed_servers: List[str]
    families: int
    read_write: bool


@dataclass
class HBCKReportEntry:
    """Structured entry for OpenSearch"""
    timestamp: str
    section_type: str
    content: str
    structured_data: Dict
    job_flow_id: str
    message_vector: List[float]


class HBCKReportParser:
    """Parser for HBase HBCK report format"""
    
    def __init__(self):
        self.cluster_summary = None
        self.region_servers = []
        self.tables = []
        self.errors = []
        self.table_summaries = []
        
    def parse_report(self, report_text: str) -> List[HBCKReportEntry]:
        """Parse the complete HBCK report"""
        lines = report_text.strip().split('\n')
        entries = []
        
        # Parse cluster summary
        cluster_summary = self._parse_cluster_summary(lines)
        if cluster_summary:
            entries.append(self._create_entry(
                'cluster_summary',
                self._format_cluster_summary(cluster_summary),
                asdict(cluster_summary)
            ))
        
        # Parse region servers
        region_servers = self._parse_region_servers(lines)
        for rs_info in region_servers:
            entries.append(self._create_entry(
                'region_server',
                self._format_region_server(rs_info),
                rs_info
            ))
        
        # Parse errors
        errors = self._parse_errors(lines)
        for error in errors:
            entries.append(self._create_entry(
                'error',
                error.description,
                asdict(error)
            ))
        
        # Parse table summaries
        table_summaries = self._parse_table_summaries(lines)
        for table_summary in table_summaries:
            entries.append(self._create_entry(
                'table_summary',
                self._format_table_summary(table_summary),
                asdict(table_summary)
            ))
        
        # Parse region split maps
        split_maps = self._parse_region_split_maps(lines)
        for table_name, split_map in split_maps.items():
            entries.append(self._create_entry(
                'region_split_map',
                f"Region split map for table {table_name}",
                {'table_name': table_name, 'split_map': split_map}
            ))
        
        return entries
    
    def _parse_cluster_summary(self, lines: List[str]) -> Optional[HBCKClusterSummary]:
        """Parse cluster summary section"""
        summary_data = {}
        
        for line in lines[:50]:  # Cluster summary is at the top
            if line.startswith('Version:'):
                summary_data['version'] = line.split(':', 1)[1].strip()
            elif line.startswith('Number of live region servers:'):
                summary_data['live_region_servers'] = int(line.split(':')[1].strip())
            elif line.startswith('Number of dead region servers:'):
                summary_data['dead_region_servers'] = int(line.split(':')[1].strip())
            elif line.startswith('Master:'):
                summary_data['master'] = line.split(':', 1)[1].strip()
            elif line.startswith('Number of backup masters:'):
                summary_data['backup_masters'] = int(line.split(':')[1].strip())
            elif line.startswith('Average load:'):
                summary_data['average_load'] = float(line.split(':')[1].strip())
            elif line.startswith('Number of requests:'):
                summary_data['number_of_requests'] = int(line.split(':')[1].strip())
            elif line.startswith('Number of regions:'):
                summary_data['number_of_regions'] = int(line.split(':')[1].strip())
            elif line.startswith('Number of regions in transition:'):
                summary_data['regions_in_transition'] = int(line.split(':')[1].strip())
        
        if summary_data:
            return HBCKClusterSummary(**summary_data)
        return None
    
    def _parse_region_servers(self, lines: List[str]) -> List[Dict]:
        """Parse region server information"""
        region_servers = []
        current_rs = None
        
        for line in lines:
            # Match RegionServer line
            rs_match = re.match(r'RegionServer: (.+?) number of regions: (\d+)', line)
            if rs_match:
                if current_rs:
                    region_servers.append(current_rs)
                current_rs = {
                    'server': rs_match.group(1),
                    'region_count': int(rs_match.group(2)),
                    'regions': []
                }
            # Match region info line
            elif current_rs and line.strip().startswith(('hbase:', 'table')):
                region_info = self._parse_region_line(line.strip())
                if region_info:
                    current_rs['regions'].append(region_info)
        
        if current_rs:
            region_servers.append(current_rs)
        
        return region_servers
    
    def _parse_region_line(self, line: str) -> Optional[Dict]:
        """Parse a single region information line"""
        # Example: table1,1500,1762830302922.3cd9bd3d8aae014c3dfe8447b1673d81. id: 1762830302922 encoded_name: 3cd9bd3d8aae014c3dfe8447b1673d81 start: 1500 end: 2000
        match = re.match(r'([^,]+),([^,]*),(\d+)\.([a-f0-9]+)\.\s+id:\s+(\d+)\s+encoded_name:\s+([a-f0-9]+)\s+start:\s+([^\s]*)\s+end:\s+([^\s]*)', line)
        if match:
            return {
                'table_name': match.group(1),
                'start_key': match.group(2),
                'region_id': match.group(3),
                'encoded_name': match.group(4),
                'id': match.group(5),
                'encoded_name_full': match.group(6),
                'start': match.group(7),
                'end': match.group(8)
            }
        return None
    
    def _parse_errors(self, lines: List[str]) -> List[HBCKError]:
        """Parse error messages"""
        errors = []
        
        for line in lines:
            if line.startswith('ERROR:'):
                error_text = line[6:].strip()
                
                # Determine error type
                error_type = 'unknown'
                table_name = None
                
                if 'Orphan region' in error_text:
                    error_type = 'orphan_region'
                    table_match = re.search(r'table (\S+)', error_text)
                    if table_match:
                        table_name = table_match.group(1)
                elif 'not in META' in error_text:
                    error_type = 'missing_in_meta'
                    table_match = re.search(r'table => (\S+),', error_text)
                    if table_match:
                        table_name = table_match.group(1)
                elif 'not in HDFS' in error_text:
                    error_type = 'missing_in_hdfs'
                    table_match = re.search(r'meta => (\S+),', error_text)
                    if table_match:
                        table_name = table_match.group(1).split(',')[0]
                elif 'hole in the region chain' in error_text:
                    error_type = 'hole_in_chain'
                elif 'inconsistency' in error_text.lower():
                    error_type = 'inconsistency'
                    table_match = re.search(r'table (\S+)', error_text)
                    if table_match:
                        table_name = table_match.group(1)
                
                errors.append(HBCKError(
                    error_type=error_type,
                    description=error_text,
                    table_name=table_name,
                    region_info=None,
                    severity='ERROR'
                ))
        
        return errors
    
    def _parse_table_summaries(self, lines: List[str]) -> List[HBCKTableSummary]:
        """Parse table summary section"""
        summaries = []
        in_summary = False
        
        for i, line in enumerate(lines):
            if line.startswith('Summary:'):
                in_summary = True
                continue
            
            if in_summary and line.startswith('Table '):
                # Example: Table table1 is okay.
                match = re.match(r'Table (\S+) is (\w+)\.', line)
                if match:
                    table_name = match.group(1)
                    status = match.group(2)
                    
                    # Look ahead for details
                    region_count = 0
                    deployed_servers = []
                    families = 1  # Default
                    
                    if i + 1 < len(lines) and 'Number of regions:' in lines[i + 1]:
                        region_count = int(lines[i + 1].split(':')[1].strip())
                    
                    if i + 2 < len(lines) and 'Deployed on:' in lines[i + 2]:
                        servers_text = lines[i + 2].split(':', 1)[1].strip()
                        deployed_servers = servers_text.split()
                    
                    summaries.append(HBCKTableSummary(
                        table_name=table_name,
                        status=status,
                        number_of_regions=region_count,
                        deployed_servers=deployed_servers,
                        families=families,
                        read_write=True
                    ))
            
            if in_summary and 'inconsistencies detected' in line:
                break
        
        return summaries
    
    def _parse_region_split_maps(self, lines: List[str]) -> Dict[str, List[str]]:
        """Parse region split map sections"""
        split_maps = {}
        current_table = None
        current_map = []
        
        for line in lines:
            # Match table split map header
            if "region split map" in line:
                table_match = re.search(r"Table '([^']+)'", line)
                if table_match:
                    if current_table and current_map:
                        split_maps[current_table] = current_map
                    current_table = table_match.group(1)
                    current_map = []
            elif current_table and (line.startswith(':') or line.startswith('null:')):
                current_map.append(line.strip())
            elif current_table and "overlap groups" in line:
                if current_map:
                    split_maps[current_table] = current_map
                current_table = None
                current_map = []
        
        return split_maps
    
    def _create_entry(self, section_type: str, content: str, structured_data: Dict) -> Dict:
        """Create a report entry dictionary"""
        return {
            'section_type': section_type,
            'content': content,
            'structured_data': structured_data
        }
    
    def _format_cluster_summary(self, summary: HBCKClusterSummary) -> str:
        """Format cluster summary for text content"""
        return f"HBase Cluster Version {summary.version}: {summary.live_region_servers} live region servers, " \
               f"{summary.number_of_regions} regions, Master: {summary.master}"
    
    def _format_region_server(self, rs_info: Dict) -> str:
        """Format region server info for text content"""
        return f"RegionServer {rs_info['server']} hosts {rs_info['region_count']} regions"
    
    def _format_table_summary(self, summary: HBCKTableSummary) -> str:
        """Format table summary for text content"""
        return f"Table {summary.table_name} status: {summary.status}, " \
               f"{summary.number_of_regions} regions across {len(summary.deployed_servers)} servers"


class OpenSearchInjector:
    """Handles OpenSearch operations"""
    
    def __init__(self, endpoint: str, use_ssl: bool = True):
        self.endpoint = endpoint
        
        # Get AWS credentials from the instance profile
        session = boto3.Session()
        credentials = session.get_credentials()
        region = session.region_name or 'us-east-1'
        
        # Create AWS auth signer
        auth = AWSV4SignerAuth(credentials, region, 'es')
        
        self.client = OpenSearch(
            hosts=[{'host': endpoint.replace('https://', '').replace('http://', ''), 'port': 443}],
            http_auth=auth,
            use_ssl=use_ssl,
            verify_certs=True,
            connection_class=RequestsHttpConnection
        )
        self.model = SentenceTransformer('all-MiniLM-L6-v2')
    
    def create_index(self, index_name: str):
        """Create OpenSearch index with vector search capability"""
        index_body = {
            "settings": {
                "index": {
                    "knn": True,
                    "knn.algo_param.ef_search": 100
                }
            },
            "mappings": {
                "properties": {
                    "timestamp": {"type": "date"},
                    "section_type": {"type": "keyword"},
                    "content": {"type": "text"},
                    "message_vector": {
                        "type": "knn_vector",
                        "dimension": 384,
                        "method": {
                            "name": "hnsw",
                            "space_type": "cosinesimil"
                        }
                    },
                    "job_flow_id": {"type": "keyword"},
                    "structured_data": {
                        "type": "object",
                        "properties": {
                            "version": {"type": "keyword"},
                            "table_name": {"type": "keyword"},
                            "error_type": {"type": "keyword"},
                            "severity": {"type": "keyword"},
                            "region_server": {"type": "keyword"},
                            "region_id": {"type": "keyword"},
                            "encoded_name": {"type": "keyword"},
                            "status": {"type": "keyword"}
                        }
                    }
                }
            }
        }
        
        if self.client.indices.exists(index=index_name):
            print(f"Index already exists: {index_name}, deleting...")
            self.client.indices.delete(index=index_name)
            print(f"Deleted existing index: {index_name}")
        
        self.client.indices.create(index=index_name, body=index_body)
        print(f"Created index: {index_name}")
    
    def generate_embeddings(self, texts: List[str]) -> List[List[float]]:
        """Generate vector embeddings for text content"""
        return self.model.encode(texts).tolist()
    
    def refresh_index(self, index_name: str) -> bool:
        """
        Refresh an index to make all recent changes immediately searchable.
        
        Args:
            index_name: Name of the index to refresh
            
        Returns:
            True if refresh was successful, False otherwise
        """
        try:
            self.client.indices.refresh(index=index_name)
            return True
        except Exception as e:
            print(f"Warning: Error during index refresh: {str(e)}")
            return False
    
    def bulk_insert(self, index_name: str, entries: List[Dict], job_flow_id: str, batch_size: int = 100):
        """Bulk insert entries into OpenSearch with batching to avoid 413 errors"""
        if not entries:
            print("No entries to insert")
            return True
            
        print(f"Processing {len(entries)} entries in batches of {batch_size}...")
        
        # Generate embeddings for all entries first
        texts = [entry['content'] for entry in entries]
        embeddings = self.generate_embeddings(texts)
        
        timestamp = datetime.utcnow().isoformat()
        total_successful = 0
        total_failed = 0
        
        # Process in batches
        for batch_num in range(0, len(entries), batch_size):
            batch_entries = entries[batch_num:batch_num + batch_size]
            batch_embeddings = embeddings[batch_num:batch_num + batch_size]
            
            print(f"  Processing batch {batch_num // batch_size + 1} ({len(batch_entries)} entries)...")
            
            # Prepare bulk data for this batch
            bulk_data = []
            for entry, embedding in zip(batch_entries, batch_embeddings):
                doc = {
                    'timestamp': timestamp,
                    'section_type': entry['section_type'],
                    'content': entry['content'],
                    'message_vector': embedding,
                    'job_flow_id': job_flow_id,
                    'structured_data': entry['structured_data']
                }
                
                bulk_data.append({'index': {'_index': index_name}})
                bulk_data.append(doc)
            
            # Execute bulk insert for this batch
            try:
                response = self.client.bulk(body=bulk_data)
                
                if response['errors']:
                    print(f"  Warning: Some items in batch failed")
                    # Count successes and failures
                    for item in response['items']:
                        if 'error' in item.get('index', {}):
                            total_failed += 1
                        else:
                            total_successful += 1
                else:
                    total_successful += len(batch_entries)
                    
                print(f"  Batch completed ({total_successful} successful so far)")
            except Exception as e:
                print(f"  Error in batch: {str(e)}")
                total_failed += len(batch_entries)
        
        print(f"Bulk insert complete: {total_successful} successful, {total_failed} failed")
        
        # Refresh the index to make documents immediately searchable
        print("Refreshing index to make documents searchable...")
        self.refresh_index(index_name)
        
        return total_failed == 0


def lambda_handler(event, context):
    """
    AWS Lambda handler for HBCK report injection
    
    Event structure:
    {
        "report_s3_bucket": "bucket-name",
        "report_s3_key": "path/to/hbck_report.txt",
        "index_name": "hbase-hbck-reports-prod",
        "job_flow_id": "j-1234567890",
        "opensearch_endpoint": "https://...",
        "opensearch_credentials": {
            "username": "admin",
            "password": "..."
        }
    }
    """
    
    try:
        # Extract parameters
        s3_bucket = event['report_s3_bucket']
        s3_key = event['report_s3_key']
        index_name = event['index_name']
        job_flow_id = event['job_flow_id']
        opensearch_endpoint = event['opensearch_endpoint']
        opensearch_creds = event['opensearch_credentials']
        
        # Download report from S3
        s3_client = boto3.client('s3')
        response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
        
        # Handle gzip if needed
        if s3_key.endswith('.gz'):
            report_text = gzip.decompress(response['Body'].read()).decode('utf-8')
        else:
            report_text = response['Body'].read().decode('utf-8')
        
        # Parse report
        parser = HBCKReportParser()
        entries = parser.parse_report(report_text)
        
        # Inject into OpenSearch
        injector = OpenSearchInjector(opensearch_endpoint)
        
        # Create index with epoch suffix
        epoch_time = int(datetime.utcnow().timestamp())
        full_index_name = f"{index_name}-{epoch_time}"
        injector.create_index(full_index_name)
        
        # Bulk insert
        injector.bulk_insert(full_index_name, entries, job_flow_id)
        
        # Count errors
        error_count = sum(1 for e in entries if e['section_type'] == 'error')
        table_count = sum(1 for e in entries if e['section_type'] == 'table_summary')
        
        return {
            'statusCode': 200,
            'body': {
                'processed_sections': len(entries),
                'errors_found': error_count,
                'tables_analyzed': table_count,
                'index_name': full_index_name,
                'processing_time_seconds': 0  # TODO: Add timing
            }
        }
        
    except Exception as e:
        print(f"Error processing HBCK report: {str(e)}")
        return {
            'statusCode': 500,
            'body': {
                'error': str(e)
            }
        }


if __name__ == '__main__':
    # For local testing
    import sys
    
    if len(sys.argv) < 5 or len(sys.argv) > 6:
        print("Usage: python inject_hbase_hbck_report_to_opensearch.py <report_file> <index_prefix> <job_flow_id> <opensearch_endpoint> [batch_size]")
        print("Example: python inject_hbase_hbck_report_to_opensearch.py hbck_report.txt hbase-hbck-reports j-1234567890 https://opensearch-endpoint:443")
        print("Example: python inject_hbase_hbck_report_to_opensearch.py hbck_report.txt hbase-hbck-reports j-1234567890 https://opensearch-endpoint:443 50")
        print()
        print("Arguments:")
        print("  batch_size          Optional: Number of entries per batch (default: 100, min: 10, max: 1000)")
        sys.exit(1)
    
    report_file = sys.argv[1]
    index_prefix = sys.argv[2]
    job_flow_id = sys.argv[3]
    opensearch_endpoint = sys.argv[4]
    
    # Parse optional batch_size parameter
    batch_size = 100  # default
    if len(sys.argv) == 6:
        try:
            batch_size = int(sys.argv[5])
            if batch_size < 10 or batch_size > 1000:
                print("Error: batch_size must be between 10 and 1000")
                sys.exit(1)
        except ValueError:
            print("Error: batch_size must be a valid integer")
            sys.exit(1)
    
    # Construct full index name: <index_prefix>_<job_flow_id> and convert to lowercase
    full_index_name = f"{index_prefix}_{job_flow_id}".lower()
    
    # Read report
    with open(report_file, 'r', encoding='utf-8') as f:
        report_text = f.read()
    
    # Parse
    parser = HBCKReportParser()
    entries = parser.parse_report(report_text)
    
    print(f"Parsed {len(entries)} entries from HBCK report")
    
    # Inject
    injector = OpenSearchInjector(opensearch_endpoint)
    injector.create_index(full_index_name)
    injector.bulk_insert(full_index_name, entries, job_flow_id, batch_size)
    
    print(f"Successfully injected HBCK report into {full_index_name}")
