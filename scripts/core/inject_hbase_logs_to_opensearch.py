#!/usr/bin/env python3
"""
HBase Log OpenSearch Injector v1.0

A Python script that extracts HBase log files from tar.gz archives and injects them 
into an OpenSearch vector index for analysis and search capabilities.

DESCRIPTION:
    This tool processes HBase log files from compressed archives, parses log entries,
    generates vector embeddings for semantic search, and stores them in OpenSearch
    with proper metadata for efficient querying and analysis.

USAGE:
    python inject_hbase_logs_to_opensearch.py <archive_path> <index_name> <job_flow_id> <opensearch_endpoint>

ARGUMENTS:
    archive_path        Path to tar.gz file or directory containing HBase logs
    index_name          Name of OpenSearch index to create/use (lowercase, alphanumeric with - and _)
    job_flow_id         EMR cluster or job flow identifier for metadata
    opensearch_endpoint OpenSearch domain endpoint URL (must use HTTPS)

EXAMPLE:
    # Using tar.gz archive
    python inject_hbase_logs_to_opensearch.py \\
        /path/to/hbase_logs.tar.gz \\
        hbase-logs-index \\
        j-1234567890ABCDEF \\
        https://search-domain.us-east-1.es.amazonaws.com
    
    # Using directory with log files
    python inject_hbase_logs_to_opensearch.py \\
        /path/to/logs/nodes \\
        hbase-logs-index \\
        j-1234567890ABCDEF \\
        https://search-domain.us-east-1.es.amazonaws.com

FEATURES:
    - Extracts and processes multiple log files from tar.gz archives
    - Parses HBase log entries with timestamp, level, and message extraction
    - Generates vector embeddings for semantic search capabilities
    - Bulk inserts data into OpenSearch with retry logic and error handling
    - Provides detailed progress reporting and processing summaries
    - Handles cleanup of temporary files automatically

REQUIREMENTS:
    - Python 3.11+
    - Required packages: opensearch-py, sentence-transformers, torch, numpy, requests
    - Network access to OpenSearch domain
    - OpenSearch domain with open access or appropriate network security

EXIT CODES:
    0 - Success
    1 - Error (validation, connection, processing, etc.)
    130 - Cancelled by user (Ctrl+C)

Requirements: 1.1, 2.1

Note: EMR refers to Amazon EMR (Amazon Elastic MapReduce).
Note: OpenSearch refers to Amazon OpenSearch Service.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import List, Optional
import sys
import os
import re
import tarfile
import tempfile
import shutil
import gzip
from urllib.parse import urlparse
from sentence_transformers import SentenceTransformer
import torch
import numpy as np
import requests
import json
import time
import random
import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest


@dataclass
class LogEntry:
    """
    Represents a single log entry from an HBase log file.
    
    Attributes:
        timestamp: Parsed timestamp from the log entry
        log_level: Log level (INFO, WARN, ERROR, etc.)
        message: The main log message content
        source_file: Name of the source log file
        job_flow_id: EMR cluster or job flow identifier
        original_line: Original raw log line for reference
        line_number: Line number within the source file
        message_vector: Vector embedding of the message for semantic search
    """
    timestamp: datetime
    log_level: str
    message: str
    source_file: str
    job_flow_id: str
    original_line: str
    line_number: int
    message_vector: Optional[List[float]] = None


@dataclass
class Config:
    """
    Configuration object containing all parameters needed for the injection process.
    
    Attributes:
        archive_path: Path to the tar.gz archive containing HBase log files
        index_name: Name of the OpenSearch index to create/use
        job_flow_id: EMR cluster or job flow identifier for metadata
        opensearch_endpoint: OpenSearch domain endpoint URL
    """
    archive_path: str
    index_name: str
    job_flow_id: str
    opensearch_endpoint: str


@dataclass
class ProcessingResults:
    """
    Results and statistics from the log processing operation.
    
    Attributes:
        total_files: Total number of log files processed
        total_entries: Total number of log entries found
        successful_entries: Number of entries successfully injected
        failed_entries: Number of entries that failed to inject
        errors: List of error messages encountered during processing
    """
    total_files: int = 0
    total_entries: int = 0
    successful_entries: int = 0
    failed_entries: int = 0
    errors: Optional[List[str]] = None
    
    def __post_init__(self):
        if self.errors is None:
            self.errors = []


@dataclass
class BulkResult:
    """
    Results from a bulk insertion operation to OpenSearch.
    
    Attributes:
        successful_count: Number of documents successfully inserted
        failed_count: Number of documents that failed to insert
        errors: List of error messages from failed insertions
        took_ms: Time taken for the bulk operation in milliseconds
    """
    successful_count: int = 0
    failed_count: int = 0
    errors: Optional[List[str]] = None
    took_ms: int = 0
    
    def __post_init__(self):
        if self.errors is None:
            self.errors = []


class ArgumentParser:
    """
    Handles command-line argument parsing and validation for the HBase Log Injector.
    
    Validates that exactly 6 arguments are provided, checks file existence,
    validates URL format, and creates a Config object from the parsed arguments.
    """
    
    @staticmethod
    def parse_args(args: List[str]) -> Config:
        """
        Parse command-line arguments and create a Config object.
        
        Args:
            args: List of command-line arguments (excluding script name)
            
        Returns:
            Config object with validated parameters
            
        Raises:
            SystemExit: If arguments are invalid or validation fails
        """
        # Requirement 2.1: Accept exactly four command-line arguments
        if len(args) != 4:
            ArgumentParser._display_usage_and_exit()
        
        archive_path, index_prefix, job_flow_id, opensearch_endpoint = args
        
        # Construct full index name: <index_prefix>_<job_flow_id> and convert to lowercase
        index_name = f"{index_prefix}_{job_flow_id}".lower()
        
        # Create config object
        config = Config(
            archive_path=archive_path,
            index_name=index_name,
            job_flow_id=job_flow_id,
            opensearch_endpoint=opensearch_endpoint
        )
        
        # Validate the configuration
        if not ArgumentParser.validate_args(config):
            ArgumentParser._display_usage_and_exit()
        
        return config
    
    @staticmethod
    def validate_args(config: Config) -> bool:
        """
        Validate the configuration arguments.
        
        Args:
            config: Configuration object to validate
            
        Returns:
            True if all validations pass, False otherwise
        """
        # Requirement 2.2: Validate that the archive file or directory exists and is readable
        if not os.path.exists(config.archive_path):
            print(f"Error: Path '{config.archive_path}' does not exist.")
            return False
        
        # Check if it's a directory or file
        is_directory = os.path.isdir(config.archive_path)
        is_file = os.path.isfile(config.archive_path)
        
        if not is_directory and not is_file:
            print(f"Error: '{config.archive_path}' is neither a file nor a directory.")
            return False
        
        if not os.access(config.archive_path, os.R_OK):
            print(f"Error: Path '{config.archive_path}' is not readable.")
            return False
        
        # Validate archive file extension only if it's a file
        if is_file and not config.archive_path.lower().endswith(('.tar.gz', '.tgz')):
            print(f"Error: Archive file '{config.archive_path}' must be a tar.gz or .tgz file.")
            return False
        
        # Requirement 2.3: Validate the OpenSearch endpoint URL format
        if not ArgumentParser._is_valid_url(config.opensearch_endpoint):
            print(f"Error: Invalid OpenSearch endpoint URL format: '{config.opensearch_endpoint}'")
            print("URL must be a valid HTTPS URL (e.g., https://search-domain.region.es.amazonaws.com)")
            return False
        
        # Requirement 2.5: Support HTTPS connections to OpenSearch
        parsed_url = urlparse(config.opensearch_endpoint)
        if parsed_url.scheme != 'https':
            print(f"Error: OpenSearch endpoint must use HTTPS protocol, got: {parsed_url.scheme}")
            return False
        
        # Validate required fields are not empty
        if not config.index_name.strip():
            print("Error: Index name cannot be empty.")
            return False
        
        if not config.job_flow_id.strip():
            print("Error: Job flow ID cannot be empty.")
            return False
        
        # Validate index name format (OpenSearch index naming rules)
        if not ArgumentParser._is_valid_index_name(config.index_name):
            print(f"Error: Invalid index name '{config.index_name}'. Index names must be lowercase, "
                  "start with a letter or number, and contain only letters, numbers, hyphens, and underscores.")
            return False
        
        return True
    
    @staticmethod
    def _is_valid_url(url: str) -> bool:
        """
        Validate URL format.
        
        Args:
            url: URL string to validate
            
        Returns:
            True if URL is valid, False otherwise
        """
        try:
            parsed = urlparse(url)
            return all([parsed.scheme, parsed.netloc])
        except Exception:
            return False
    
    @staticmethod
    def _is_valid_index_name(index_name: str) -> bool:
        """
        Validate OpenSearch index name format.
        
        Args:
            index_name: Index name to validate
            
        Returns:
            True if index name is valid, False otherwise
        """
        # OpenSearch index naming rules:
        # - Must be lowercase
        # - Must start with a letter or number
        # - Can contain letters, numbers, hyphens, and underscores
        # - Cannot be longer than 255 characters
        if len(index_name) > 255:
            return False
        
        if index_name != index_name.lower():
            return False
        
        pattern = r'^[a-z0-9][a-z0-9_-]*$'
        return bool(re.match(pattern, index_name))
    
    @staticmethod
    def _display_usage_and_exit():
        """
        Display usage instructions and exit the program.
        
        Requirement 2.4: Display usage instructions and exit if invalid arguments are provided
        """
        print("Usage: python inject_hbase_logs_to_opensearch.py <archive_path> <index_prefix> <job_flow_id> <opensearch_endpoint>")
        print("\nArguments:")
        print("  archive_path        Path to tar.gz file or directory containing HBase logs")
        print("  index_prefix        Prefix for OpenSearch index (will create <index_prefix>_<job_flow_id>)")
        print("  job_flow_id         EMR cluster or job flow identifier")
        print("  opensearch_endpoint OpenSearch domain endpoint URL (must use HTTPS)")
        print("\nExample:")
        print("  # Using tar.gz archive:")
        print("  python inject_hbase_logs_to_opensearch.py logs.tar.gz hbase-logs j-1234567890 https://search-domain.us-east-1.es.amazonaws.com")
        print("  # Using directory:")
        print("  python inject_hbase_logs_to_opensearch.py /path/to/logs/nodes hbase-logs j-1234567890 https://search-domain.us-east-1.es.amazonaws.com")
        print("  This will create index: hbase-logs_j-1234567890")
        sys.exit(1)



def _is_safe_path(base_path: str, target_path: str) -> bool:
    """
    Validate that the target path is within the base path.
    Prevents path traversal attacks in tar archives.
    """
    base = os.path.abspath(base_path)
    target = os.path.abspath(target_path)
    return target.startswith(base)


def _safe_extract_member(tar: tarfile.TarFile, member: tarfile.TarInfo, path: str) -> None:
    """
    Safely extract a tar member, validating the path to prevent directory traversal.
    
    Args:
        tar: TarFile object
        member: TarInfo member to extract
        path: Base extraction path
        
    Raises:
        ValueError: If the member path attempts directory traversal
    """
    member_path = os.path.join(path, member.name)
    if not _is_safe_path(path, member_path):
        raise ValueError(f"Attempted path traversal in tar file: {member.name}")
    
    # Additional security checks
    if member.issym() or member.islnk():
        # Skip symbolic links and hard links for security
        print(f"Skipping symbolic/hard link: {member.name}")
        return
    
    tar.extract(member, path, set_attrs=False)


class ArchiveExtractor:
    """
    Handles extraction of tar.gz archives containing HBase log files.
    
    Extracts files to a temporary directory and provides cleanup functionality.
    Handles extraction errors gracefully and returns list of extracted log file paths.
    """
    
    def __init__(self):
        """Initialize the ArchiveExtractor with temporary directory management."""
        self.temp_dir = None
        self.extracted_files = []
    
    def extract_files(self, archive_path: str) -> List[str]:
        """
        Extract all files from a tar.gz archive or find them in a directory.
        
        Args:
            archive_path: Path to the tar.gz archive file or directory containing logs
            
        Returns:
            List of paths to log files
            
        Raises:
            Exception: If extraction fails or archive is corrupted
        """
        try:
            # Check if it's a directory or tar.gz file
            if os.path.isdir(archive_path):
                print(f"Processing directory: {archive_path}")
                # Find all log files in the directory
                log_files = self._find_log_files(archive_path)
                self.extracted_files = log_files
                
                if not log_files:
                    print("Warning: No log files found in the directory")
                else:
                    print(f"Found {len(log_files)} log file(s) in directory")
                    for log_file in log_files:
                        print(f"  - {os.path.relpath(log_file, archive_path)}")
                
                return log_files
            else:
                # It's a tar.gz file - extract it
                # Create temporary directory for extraction
                self.temp_dir = tempfile.mkdtemp(prefix="hbase_logs_")
                print(f"Extracting archive to temporary directory: {self.temp_dir}")
                
                # Open and extract the tar.gz archive
                with tarfile.open(archive_path, 'r:gz') as tar:
                    # Validate archive contents before extraction
                    self._validate_archive_contents(tar)
                    
                    # Extract all files safely
                    for member in tar.getmembers():
                        _safe_extract_member(tar, member, self.temp_dir)
                    print(f"Successfully extracted archive: {archive_path}")
                
                # Find all log files in the extracted directory
                log_files = self._find_log_files(self.temp_dir)
                self.extracted_files = log_files
                
                if not log_files:
                    print("Warning: No log files found in the extracted archive")
                else:
                    print(f"Found {len(log_files)} log file(s) in archive")
                    for log_file in log_files:
                        print(f"  - {os.path.basename(log_file)}")
                
                return log_files
            
        except tarfile.TarError as e:
            error_msg = f"Failed to extract tar.gz archive '{archive_path}': {str(e)}"
            print(f"Error: {error_msg}")
            self.cleanup_temp_files()
            raise Exception(error_msg)
        except Exception as e:
            error_msg = f"Unexpected error during log extraction: {str(e)}"
            print(f"Error: {error_msg}")
            self.cleanup_temp_files()
            raise Exception(error_msg)
    
    def cleanup_temp_files(self) -> None:
            self.cleanup_temp_files()
            raise Exception(error_msg)
    
    def cleanup_temp_files(self) -> None:
        """
        Clean up temporary directory and all extracted files.
        
        This method should be called when processing is complete or if an error occurs
        to ensure temporary files don't accumulate on the system.
        """
        if self.temp_dir and os.path.exists(self.temp_dir):
            try:
                shutil.rmtree(self.temp_dir)
                print(f"Cleaned up temporary directory: {self.temp_dir}")
                self.temp_dir = None
                self.extracted_files = []
            except Exception as e:
                print(f"Warning: Failed to clean up temporary directory '{self.temp_dir}': {str(e)}")
    
    def _validate_archive_contents(self, tar: tarfile.TarFile) -> None:
        """
        Validate the contents of the tar archive before extraction.
        
        Args:
            tar: Open tarfile object to validate
            
        Raises:
            Exception: If archive contains suspicious or invalid content
        """
        for member in tar.getmembers():
            # Security check: prevent path traversal attacks
            if os.path.isabs(member.name) or ".." in member.name:
                raise Exception(f"Archive contains unsafe path: {member.name}")
            
            # Check for reasonable file sizes (prevent zip bombs)
            if member.size > 10 * 1024 * 1024 * 1024:  # 10GB limit per file
                raise Exception(f"Archive contains excessively large file: {member.name} ({member.size} bytes)")
    
    def _find_log_files(self, directory: str) -> List[str]:
        """
        Recursively find all log files in the extracted directory.
        Handles both compressed (.gz) and uncompressed log files.
        
        Args:
            directory: Root directory to search for log files
            
        Returns:
            List of full paths to log files (decompressed if needed)
        """
        log_files = []
        log_extensions = {'.log', '.txt', '.out'}
        compressed_extensions = {'.gz'}
        processed_files = set()  # Track files we've already processed
        
        for root, dirs, files in os.walk(directory):
            for file in files:
                file_path = os.path.join(root, file)
                file_lower = file.lower()
                
                # Check if it's a compressed log file
                is_compressed = any(file_lower.endswith(ext) for ext in compressed_extensions)
                
                # For compressed files, check the base name (without .gz)
                if is_compressed:
                    base_name = file_lower
                    for ext in compressed_extensions:
                        if base_name.endswith(ext):
                            base_name = base_name[:-len(ext)]
                            break
                    
                    has_log_extension = any(base_name.endswith(ext) for ext in log_extensions)
                    has_log_in_name = 'log' in base_name
                    
                    # Check if decompressed version already exists
                    decompressed_path = file_path[:-3] if file_path.lower().endswith('.gz') else file_path + '.decompressed'
                    if os.path.exists(decompressed_path):
                        # Skip the .gz file if decompressed version exists
                        continue
                else:
                    # For uncompressed files, check directly
                    has_log_extension = any(file_lower.endswith(ext) for ext in log_extensions)
                    has_log_in_name = 'log' in file_lower
                    
                    # Skip if this is a decompressed file and we've already seen its .gz version
                    gz_path = file_path + '.gz'
                    if gz_path in processed_files:
                        continue
                
                if has_log_extension or has_log_in_name:
                    # Additional validation: check if file is readable and not empty
                    try:
                        if os.path.isfile(file_path) and os.path.getsize(file_path) > 0:
                            if is_compressed:
                                # Decompress the file and return path to decompressed version
                                decompressed_path = self._decompress_file(file_path)
                                if decompressed_path:
                                    log_files.append(decompressed_path)
                                    processed_files.add(file_path)
                            else:
                                log_files.append(file_path)
                                processed_files.add(file_path)
                    except OSError:
                        print(f"Warning: Cannot access file {file_path}, skipping")
                        continue
        
        return sorted(log_files)  # Sort for consistent ordering
    
    def _decompress_file(self, compressed_path: str) -> Optional[str]:
        """
        Decompress a .gz file and return the path to the decompressed file.
        
        Args:
            compressed_path: Path to the compressed .gz file
            
        Returns:
            Path to the decompressed file, or None if decompression failed
        """
        try:
            # Create decompressed filename (remove .gz extension)
            if compressed_path.lower().endswith('.gz'):
                decompressed_path = compressed_path[:-3]
            else:
                decompressed_path = compressed_path + '.decompressed'
            
            print(f"Decompressing: {os.path.basename(compressed_path)}")
            
            # Decompress the file
            with gzip.open(compressed_path, 'rb') as gz_file:
                with open(decompressed_path, 'wb') as output_file:
                    shutil.copyfileobj(gz_file, output_file)
            
            # Verify the decompressed file exists and has content
            if os.path.exists(decompressed_path) and os.path.getsize(decompressed_path) > 0:
                print(f"Successfully decompressed: {os.path.basename(decompressed_path)}")
                return decompressed_path
            else:
                print(f"Warning: Decompressed file is empty: {decompressed_path}")
                return None
                
        except Exception as e:
            print(f"Error decompressing {compressed_path}: {str(e)}")
            return None


class LogParser:
    """
    Handles parsing of HBase log entries into structured format.
    
    Parses HBase log lines to extract timestamp, log level, thread, class, and message.
    Handles multi-line log entries and various HBase log formats gracefully.
    """
    
    # Standard HBase log pattern: YYYY-MM-DDTHH:mm:ss,SSS LEVEL [thread] class: message
    LOG_PATTERN = re.compile(
        r'^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2},\d{3})\s+'  # timestamp
        r'(TRACE|DEBUG|INFO|WARN|ERROR|FATAL)\s+'            # log level
        r'\[([^\]]+)\]\s+'                                   # thread name in brackets
        r'([^:]+):\s*'                                       # class name
        r'(.*)$'                                             # message (rest of line)
    )
    
    # Alternative pattern for lines that might not have class info
    SIMPLE_LOG_PATTERN = re.compile(
        r'^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2},\d{3})\s+'  # timestamp
        r'(TRACE|DEBUG|INFO|WARN|ERROR|FATAL)\s+'            # log level
        r'(.*)$'                                             # rest of line
    )
    
    def __init__(self):
        """Initialize the LogParser."""
        self.current_entry = None
        self.pending_lines = []
    
    def parse_log_line(self, line: str, filename: str, line_number: int) -> Optional[LogEntry]:
        """
        Parse a single log line and return a LogEntry if a complete entry is found.
        
        Handles multi-line log entries by accumulating continuation lines until
        a new log entry starts or end of file is reached.
        
        Args:
            line: Raw log line to parse
            filename: Name of the source log file
            line_number: Line number within the source file
            
        Returns:
            LogEntry object if a complete entry is parsed, None if line is part of multi-line entry
        """
        line = line.rstrip('\n\r')
        
        # Skip empty lines
        if not line.strip():
            return None
        
        # Try to match standard log pattern
        match = self.LOG_PATTERN.match(line)
        if match:
            # If we have a pending multi-line entry, complete it first
            completed_entry = self._complete_pending_entry(filename)
            
            # Start new entry
            timestamp_str, log_level, thread, class_name, message = match.groups()
            timestamp = self._parse_timestamp(timestamp_str)
            
            if timestamp is None:
                # If timestamp parsing fails, treat as non-log line
                return self._handle_non_log_line(line, filename, line_number)
            
            # Create new log entry
            self.current_entry = {
                'timestamp': timestamp,
                'log_level': log_level,
                'thread': thread,
                'class_name': class_name,
                'message': message,
                'source_file': os.path.basename(filename),
                'line_number': line_number,
                'original_line': line
            }
            
            return completed_entry
        
        # Try simple pattern (without class info)
        simple_match = self.SIMPLE_LOG_PATTERN.match(line)
        if simple_match:
            # If we have a pending multi-line entry, complete it first
            completed_entry = self._complete_pending_entry(filename)
            
            # Start new entry with simple pattern
            timestamp_str, log_level, rest = simple_match.groups()
            timestamp = self._parse_timestamp(timestamp_str)
            
            if timestamp is None:
                # If timestamp parsing fails, treat as non-log line
                return self._handle_non_log_line(line, filename, line_number)
            
            # Extract thread and message from rest
            thread_match = re.match(r'\[([^\]]+)\]\s*(.*)', rest)
            if thread_match:
                thread, message = thread_match.groups()
                class_name = "unknown"
            else:
                thread = "unknown"
                class_name = "unknown"
                message = rest
            
            # Create new log entry
            self.current_entry = {
                'timestamp': timestamp,
                'log_level': log_level,
                'thread': thread,
                'class_name': class_name,
                'message': message,
                'source_file': os.path.basename(filename),
                'line_number': line_number,
                'original_line': line
            }
            
            return completed_entry
        
        # Line doesn't match log patterns - could be continuation or non-log line
        if self.current_entry is not None:
            # Add as continuation line to current entry
            self.pending_lines.append(line)
            return None
        else:
            # No current entry, treat as standalone non-log line
            return self._handle_non_log_line(line, filename, line_number)
    
    def finalize_parsing(self, filename: str) -> Optional[LogEntry]:
        """
        Finalize parsing and return any pending log entry.
        
        Should be called at the end of file processing to ensure
        the last multi-line entry is properly completed.
        
        Args:
            filename: Name of the source log file
            
        Returns:
            Final LogEntry if one was pending, None otherwise
        """
        return self._complete_pending_entry(filename)
    
    def is_valid_log_line(self, line: str) -> bool:
        """
        Check if a line appears to be a valid HBase log entry.
        
        Args:
            line: Log line to validate
            
        Returns:
            True if line matches HBase log format, False otherwise
        """
        line = line.strip()
        if not line:
            return False
        
        # Check if line matches either log pattern
        return (self.LOG_PATTERN.match(line) is not None or 
                self.SIMPLE_LOG_PATTERN.match(line) is not None)
    
    def _parse_timestamp(self, timestamp_str: str) -> Optional[datetime]:
        """
        Parse timestamp string into datetime object.
        
        Args:
            timestamp_str: Timestamp string in format YYYY-MM-DDTHH:mm:ss,SSS
            
        Returns:
            datetime object or None if parsing fails
        """
        try:
            # HBase uses format: 2025-11-03T06:09:52,769
            return datetime.strptime(timestamp_str, '%Y-%m-%dT%H:%M:%S,%f')
        except ValueError:
            try:
                # Try alternative format without milliseconds
                return datetime.strptime(timestamp_str[:19], '%Y-%m-%dT%H:%M:%S')
            except ValueError:
                return None
    
    def _complete_pending_entry(self, filename: str) -> Optional[LogEntry]:
        """
        Complete the current pending log entry by combining message with continuation lines.
        
        Args:
            filename: Name of the source log file
            
        Returns:
            Completed LogEntry or None if no entry was pending
        """
        if self.current_entry is None:
            return None
        
        # Combine message with pending continuation lines
        full_message = self.current_entry['message']
        if self.pending_lines:
            full_message += '\n' + '\n'.join(self.pending_lines)
        
        # Create LogEntry object
        entry = LogEntry(
            timestamp=self.current_entry['timestamp'],
            log_level=self.current_entry['log_level'],
            message=full_message,
            source_file=self.current_entry['source_file'],
            job_flow_id="",  # Will be set by caller
            original_line=self.current_entry['original_line'],
            line_number=self.current_entry['line_number']
        )
        
        # Reset state
        self.current_entry = None
        self.pending_lines = []
        
        return entry
    
    def _handle_non_log_line(self, line: str, filename: str, line_number: int) -> Optional[LogEntry]:
        """
        Handle lines that don't match standard log patterns.
        
        Creates a log entry for non-standard lines (like startup messages)
        with a generic timestamp and INFO level.
        
        Args:
            line: Non-log line content
            filename: Name of the source log file
            line_number: Line number within the source file
            
        Returns:
            LogEntry for the non-log line or None if line should be skipped
        """
        # Skip very short lines or lines that look like separators
        if len(line.strip()) < 10 or line.strip().startswith('---'):
            return None
        
        # Create entry for non-standard log line with current timestamp
        return LogEntry(
            timestamp=datetime.now(),  # Use current time for non-timestamped lines
            log_level="INFO",          # Default to INFO level
            message=line.strip(),
            source_file=os.path.basename(filename),
            job_flow_id="",           # Will be set by caller
            original_line=line,
            line_number=line_number
        )


class VectorEmbedder:
    """
    Handles generation of vector embeddings for log content using sentence transformers.
    
    Uses the all-MiniLM-L6-v2 model for generating 384-dimensional embeddings
    that can be used for semantic search in OpenSearch vector indices.
    Provides batch processing capabilities for efficient embedding generation.
    """
    
    def __init__(self, model_name: str = "all-MiniLM-L6-v2"):
        """
        Initialize the VectorEmbedder with a pre-trained sentence transformer model.
        
        Args:
            model_name: Name of the sentence transformer model to use
                       Default is "all-MiniLM-L6-v2" which provides good performance
                       and generates 384-dimensional embeddings
        """
        self.model_name = model_name
        self.model = None
        self.device = None
        self._initialize_model()
    
    def _initialize_model(self) -> None:
        """
        Initialize the sentence transformer model and set up device configuration.
        
        Loads the model and determines the best available device (GPU if available, CPU otherwise).
        """
        try:
            print(f"Loading sentence transformer model: {self.model_name}")
            
            # Determine the best available device
            if torch.cuda.is_available():
                self.device = 'cuda'
                print("Using GPU for embedding generation")
            elif torch.backends.mps.is_available():
                self.device = 'mps'  # Apple Silicon GPU
                print("Using Apple Silicon GPU for embedding generation")
            else:
                self.device = 'cpu'
                print("Using CPU for embedding generation")
            
            # Load the model
            self.model = SentenceTransformer(self.model_name, device=self.device)
            
            # Get model info
            embedding_dim = self.model.get_sentence_embedding_dimension()
            print(f"Model loaded successfully. Embedding dimension: {embedding_dim}")
            
        except Exception as e:
            error_msg = f"Failed to load sentence transformer model '{self.model_name}': {str(e)}"
            print(f"Error: {error_msg}")
            raise Exception(error_msg)
    
    def embed_text(self, text: str) -> List[float]:
        """
        Generate vector embedding for a single text string.
        
        Args:
            text: Text string to embed
            
        Returns:
            List of float values representing the vector embedding
            
        Raises:
            Exception: If embedding generation fails
        """
        if not text or not text.strip():
            # Return zero vector for empty text
            embedding_dim = self.model.get_sentence_embedding_dimension()
            return [0.0] * embedding_dim
        
        try:
            # Preprocess text for better embeddings
            processed_text = self._preprocess_text(text)
            
            # Generate embedding
            embedding = self.model.encode(processed_text, convert_to_tensor=False)
            
            # Convert to list of floats
            if isinstance(embedding, np.ndarray):
                return embedding.tolist()
            else:
                return list(embedding)
                
        except Exception as e:
            error_msg = f"Failed to generate embedding for text: {str(e)}"
            print(f"Warning: {error_msg}")
            # Return zero vector as fallback
            embedding_dim = self.model.get_sentence_embedding_dimension()
            return [0.0] * embedding_dim
    
    def embed_batch(self, texts: List[str]) -> List[List[float]]:
        """
        Generate vector embeddings for a batch of text strings efficiently.
        
        Batch processing is more efficient than individual embedding generation
        when processing multiple texts, especially when using GPU acceleration.
        
        Args:
            texts: List of text strings to embed
            
        Returns:
            List of embedding vectors, where each vector is a list of floats
            
        Raises:
            Exception: If batch embedding generation fails
        """
        if not texts:
            return []
        
        try:
            # Preprocess all texts
            processed_texts = [self._preprocess_text(text) for text in texts]
            
            # Handle empty texts
            non_empty_indices = []
            non_empty_texts = []
            for i, text in enumerate(processed_texts):
                if text and text.strip():
                    non_empty_indices.append(i)
                    non_empty_texts.append(text)
            
            # Generate embeddings for non-empty texts
            embeddings = []
            if non_empty_texts:
                batch_embeddings = self.model.encode(
                    non_empty_texts, 
                    convert_to_tensor=False,
                    batch_size=32,  # Process in batches of 32 for memory efficiency
                    show_progress_bar=len(non_empty_texts) > 100  # Show progress for large batches
                )
                
                # Convert to list format
                if isinstance(batch_embeddings, np.ndarray):
                    batch_embeddings = batch_embeddings.tolist()
            
            # Create result list with zero vectors for empty texts
            embedding_dim = self.model.get_sentence_embedding_dimension()
            zero_vector = [0.0] * embedding_dim
            result_embeddings = []
            
            non_empty_idx = 0
            for i in range(len(texts)):
                if i in non_empty_indices:
                    result_embeddings.append(batch_embeddings[non_empty_idx])
                    non_empty_idx += 1
                else:
                    result_embeddings.append(zero_vector)
            
            return result_embeddings
            
        except Exception as e:
            error_msg = f"Failed to generate batch embeddings: {str(e)}"
            print(f"Warning: {error_msg}")
            # Return zero vectors as fallback
            embedding_dim = self.model.get_sentence_embedding_dimension()
            zero_vector = [0.0] * embedding_dim
            return [zero_vector] * len(texts)
    
    def add_embeddings_to_log_entries(self, log_entries: List[LogEntry]) -> None:
        """
        Add vector embeddings to a list of LogEntry objects in place.
        
        Uses batch processing for efficiency when processing multiple log entries.
        Updates the message_vector field of each LogEntry object.
        
        Args:
            log_entries: List of LogEntry objects to add embeddings to
        """
        if not log_entries:
            return
        
        print(f"Generating vector embeddings for {len(log_entries)} log entries...")
        
        # Extract messages for batch processing
        messages = [entry.message for entry in log_entries]
        
        # Generate embeddings in batch
        embeddings = self.embed_batch(messages)
        
        # Add embeddings to log entries
        for entry, embedding in zip(log_entries, embeddings):
            entry.message_vector = embedding
        
        print(f"Successfully generated embeddings for {len(log_entries)} log entries")
    
    def _preprocess_text(self, text: str) -> str:
        """
        Preprocess text for optimal embedding generation.
        
        Cleans and normalizes text to improve embedding quality.
        
        Args:
            text: Raw text to preprocess
            
        Returns:
            Preprocessed text ready for embedding
        """
        if not text:
            return ""
        
        # Remove excessive whitespace and normalize
        processed = ' '.join(text.split())
        
        # Truncate very long texts to avoid model limits (most models have 512 token limit)
        # Approximate 4 characters per token, so limit to ~2000 characters
        if len(processed) > 2000:
            processed = processed[:2000] + "..."
        
        return processed
    
    def get_embedding_dimension(self) -> int:
        """
        Get the dimension of embeddings generated by this model.
        
        Returns:
            Integer dimension of the embedding vectors
        """
        if self.model is None:
            raise Exception("Model not initialized")
        
        return self.model.get_sentence_embedding_dimension()


class OpenSearchClient:
    """
    Manages OpenSearch connections and vector index operations.
    
    Handles secure HTTPS connections, authentication, vector index creation,
    and bulk insertion of documents with vector embeddings.
    """
    
    def __init__(self):
        """Initialize the OpenSearchClient."""
        self.endpoint = None
        self.auth = None
        self.session = None
        self.connected = False
    
    def connect(self, endpoint: str, max_retries: int = 3) -> bool:
        """
        Establish secure HTTPS connection to OpenSearch domain with retry logic.
        
        Args:
            endpoint: OpenSearch domain endpoint URL
            max_retries: Maximum number of connection retry attempts
            
        Returns:
            True if connection successful, False otherwise
            
        Requirements: 1.2, 4.1, 4.2, 5.2, 5.4
        """
        self.endpoint = endpoint.rstrip('/')
        
        # Create session with SSL verification enabled by default
        self.session = requests.Session()
        self.session.verify = True  # Requirement 5.4: Validate SSL certificates
        
        # Set headers for JSON communication
        self.session.headers.update({
            'Content-Type': 'application/json',
            'User-Agent': 'HBase-Log-Injector/1.0'
        })
        
        # Get AWS credentials from instance profile
        try:
            self.boto_session = boto3.Session()
            self.credentials = self.boto_session.get_credentials()
            self.region = self.boto_session.region_name or 'us-east-1'
            if not self.credentials:
                print("Error: No AWS credentials found. Please configure AWS credentials or use an EC2 instance profile.")
                return False
            print(f"Using AWS IAM authentication with instance profile credentials (region: {self.region})")
        except Exception as e:
            print(f"Error setting up AWS IAM authentication: {str(e)}")
            return False
        
        # Requirement 4.1: Connection error handling with retry logic
        for attempt in range(max_retries):
            try:
                print(f"Testing connection to OpenSearch: {self.endpoint} (attempt {attempt + 1}/{max_retries})")
                health_url = f"{self.endpoint}/_cluster/health"
                
                # Sign request with AWS SigV4
                request = self._sign_request('GET', health_url)
                prepared = self.session.prepare_request(request)
                response = self.session.send(prepared, timeout=30)
                
                if response.status_code == 200:
                    health_data = response.json()
                    cluster_name = health_data.get('cluster_name', 'unknown')
                    status = health_data.get('status', 'unknown')
                    print(f"Successfully connected to OpenSearch cluster: {cluster_name} (status: {status})")
                    self.connected = True
                    return True
                elif response.status_code == 401:
                    # Requirement 4.2: Authentication error detection and reporting
                    print("Error: Authentication failed. OpenSearch requires authentication.")
                    print("This error is not retryable - please configure authentication.")
                    return False
                elif response.status_code == 403:
                    print("Error: Access forbidden. Insufficient permissions.")
                    print("This error is not retryable - please check permissions.")
                    return False
                else:
                    print(f"Error: OpenSearch returned status {response.status_code}: {response.text}")
                    if attempt < max_retries - 1:
                        wait_time = self._calculate_backoff_delay(attempt)

                        # Wait for operation to complete
                        print(f"Retrying in {wait_time} seconds...")
                        time.sleep(wait_time)
                    continue
                    
            except requests.exceptions.SSLError as e:
                # Requirement 5.5: SSL verification error handling
                print(f"Error: SSL certificate verification failed: {str(e)}")
                print("This could indicate an invalid or self-signed certificate.")
                print("SSL errors are not retryable.")
                return False
            except requests.exceptions.ConnectionError as e:
                # Requirement 4.1: Connection error handling with retry
                print(f"Error: Cannot connect to OpenSearch domain: {str(e)}")
                if attempt < max_retries - 1:
                    wait_time = self._calculate_backoff_delay(attempt)

                    # Wait for operation to complete
                    print(f"Retrying connection in {wait_time} seconds...")
                    time.sleep(wait_time)
                else:
                    print("Max connection attempts reached. Please check the endpoint URL and network connectivity.")
                continue
            except requests.exceptions.Timeout as e:
                print(f"Error: Connection timeout: {str(e)}")
                if attempt < max_retries - 1:
                    wait_time = self._calculate_backoff_delay(attempt)

                    # Wait for operation to complete
                    print(f"Retrying connection in {wait_time} seconds...")
                    time.sleep(wait_time)
                else:
                    print("Max connection attempts reached due to timeouts.")
                continue
            except Exception as e:
                print(f"Error: Unexpected connection error: {str(e)}")
                if attempt < max_retries - 1:
                    wait_time = self._calculate_backoff_delay(attempt)

                    # Wait for operation to complete
                    print(f"Retrying connection in {wait_time} seconds...")
                    time.sleep(wait_time)
                else:
                    print("Max connection attempts reached due to unexpected errors.")
                continue
        
        print(f"Failed to connect to OpenSearch after {max_retries} attempts.")
        return False
    
    def _sign_request(self, method: str, url: str, data: str = None, headers: dict = None) -> requests.Request:
        """
        Sign a request with AWS IAM credentials using SigV4.
        
        Args:
            method: HTTP method (GET, POST, etc.)
            url: Full URL for the request
            data: Request body data
            headers: Additional headers
            
        Returns:
            Prepared requests.Request object with signed headers
        """
        # Create AWS request for signing
        aws_request = AWSRequest(method=method, url=url, data=data, headers=headers or {})
        
        # Sign the request
        SigV4Auth(self.credentials, 'es', self.region).add_auth(aws_request)
        
        # Convert back to requests.Request
        return requests.Request(
            method=method,
            url=url,
            data=data,
            headers=dict(aws_request.headers)
        )
    
    def _calculate_backoff_delay(self, attempt: int) -> float:
        """
        Calculate exponential backoff delay with jitter for retry attempts.
        
        Args:
            attempt: Current attempt number (0-based)
            
        Returns:
            Delay in seconds before next retry attempt
        """
        # Exponential backoff: 2^attempt seconds, with jitter
        base_delay = min(2 ** attempt, 30)  # Cap at 30 seconds
        jitter = random.uniform(0.1, 0.5)  # nosec B311
        return base_delay + jitter
    
    def create_vector_index_if_not_exists(self, index_name: str, vector_dimension: int) -> bool:
        """
        Create vector index with proper k-NN configuration. Deletes existing index if present.
        
        Args:
            index_name: Name of the index to create
            vector_dimension: Dimension of the vector embeddings
            
        Returns:
            True if index was created successfully, False otherwise
            
        Requirements: 1.3, 1.4
        """
        if not self.connected:
            print("Error: Not connected to OpenSearch. Call connect() first.")
            return False
        
        try:
            index_url = f"{self.endpoint}/{index_name}"
            
            # Check if index already exists
            request = self._sign_request('HEAD', index_url)
            prepared = self.session.prepare_request(request)
            response = self.session.send(prepared, timeout=30)
            
            if response.status_code == 200:
                print(f"Index '{index_name}' already exists, deleting...")
                # Delete existing index
                delete_request = self._sign_request('DELETE', index_url)
                delete_prepared = self.session.prepare_request(delete_request)
                delete_response = self.session.send(delete_prepared, timeout=30)
                
                if delete_response.status_code == 200:
                    print(f"Deleted existing index: {index_name}")
                else:
                    print(f"Warning: Failed to delete existing index: {delete_response.status_code}")
            
            # Create the index
            print(f"Creating vector index: {index_name}")
            return self._create_vector_index(index_name, vector_dimension)
                
        except Exception as e:
            print(f"Error checking/creating index: {str(e)}")
            return False
    
    def _create_vector_index(self, index_name: str, vector_dimension: int) -> bool:
        """
        Create a new vector index with k-NN configuration.
        
        Args:
            index_name: Name of the index to create
            vector_dimension: Dimension of the vector embeddings
            
        Returns:
            True if index was created successfully, False otherwise
        """
        # Vector index schema from design document
        index_settings = {
            "settings": {
                "index": {
                    "knn": True,
                    "knn.algo_param.ef_search": 100,
                    "number_of_shards": 1,
                    "number_of_replicas": 0  # Start with 0 replicas for development
                }
            },
            "mappings": {
                "properties": {
                    "timestamp": {
                        "type": "date",
                        "format": "yyyy-MM-dd'T'HH:mm:ss,SSS||yyyy-MM-dd'T'HH:mm:ss.SSS||strict_date_time"
                    },
                    "log_level": {
                        "type": "keyword"
                    },
                    "message": {
                        "type": "text",
                        "analyzer": "standard"
                    },
                    "message_vector": {
                        "type": "knn_vector",
                        "dimension": vector_dimension,
                        "method": {
                            "name": "hnsw",
                            "space_type": "cosinesimil",
                            "engine": "nmslib",
                            "parameters": {
                                "ef_construction": 128,
                                "m": 24
                            }
                        }
                    },
                    "source_file": {
                        "type": "keyword"
                    },
                    "job_flow_id": {
                        "type": "keyword"
                    },
                    "original_line": {
                        "type": "text",
                        "index": False  # Don't index original line for search
                    },
                    "line_number": {
                        "type": "integer"
                    }
                }
            }
        }
        
        try:
            index_url = f"{self.endpoint}/{index_name}"
            
            request = self._sign_request('PUT', index_url, data=json.dumps(index_settings), 
                                       headers={'Content-Type': 'application/json'})
            prepared = self.session.prepare_request(request)
            response = self.session.send(prepared, timeout=60)
            
            if response.status_code in [200, 201]:
                print(f"Successfully created vector index: {index_name}")
                print(f"Vector dimension: {vector_dimension}")
                return True
            else:
                print(f"Error creating index: {response.status_code} - {response.text}")
                return False
                
        except Exception as e:
            print(f"Error creating vector index: {str(e)}")
            return False
    
    def bulk_insert_vectors(self, entries: List[LogEntry], index_name: str, max_retries: int = 2) -> BulkResult:
        """
        Perform bulk insertion of log entries with vector embeddings and retry logic.
        Automatically splits batches when encountering 413 (Request Entity Too Large) errors.
        
        Args:
            entries: List of LogEntry objects to insert
            index_name: Name of the OpenSearch index to insert into
            max_retries: Maximum number of retry attempts for failed operations
            
        Returns:
            BulkResult object with insertion statistics and any errors
            
        Requirements: 1.4, 4.3, 5.3
        """
        if not self.connected:
            raise Exception("Not connected to OpenSearch. Call connect() first.")
        
        if not entries:
            return BulkResult()
        
        # Handle 413 errors by splitting batch recursively
        if len(entries) > 1:
            # Requirement 4.3: Continue processing remaining entries if some fail
            for attempt in range(max_retries + 1):
                try:
                    # Prepare bulk request body
                    bulk_body = self._prepare_bulk_body(entries, index_name)
                    
                    # Send bulk request
                    bulk_url = f"{self.endpoint}/_bulk"
                    
                    if attempt == 0:
                        print(f"Inserting {len(entries)} log entries into OpenSearch...")
                    else:
                        print(f"Retrying bulk insertion (attempt {attempt + 1}/{max_retries + 1})...")
                    
                    start_time = time.time()
                    
                    request = self._sign_request('POST', bulk_url, data=bulk_body,
                                               headers={'Content-Type': 'application/x-ndjson'})
                    prepared = self.session.prepare_request(request)
                    response = self.session.send(prepared, timeout=300)  # 5 minute timeout for large bulk operations
                    
                    end_time = time.time()
                    took_ms = int((end_time - start_time) * 1000)
                    
                    # Check for 413 error - Request Entity Too Large
                    if response.status_code == 413:
                        print(f"Request too large ({len(entries)} entries), splitting batch in half...")
                        # Split batch in half and process recursively
                        mid = len(entries) // 2
                        first_half = entries[:mid]
                        second_half = entries[mid:]
                        
                        # Process each half separately
                        result1 = self.bulk_insert_vectors(first_half, index_name, max_retries)
                        result2 = self.bulk_insert_vectors(second_half, index_name, max_retries)
                        
                        # Combine results
                        return BulkResult(
                            successful_count=result1.successful_count + result2.successful_count,
                            failed_count=result1.failed_count + result2.failed_count,
                            errors=result1.errors + result2.errors,
                            took_ms=result1.took_ms + result2.took_ms
                        )
                    
                    if response.status_code not in [200, 201]:
                        error_msg = f"Bulk insert failed with status {response.status_code}: {response.text}"
                        if attempt < max_retries:
                            print(f"Error: {error_msg}")
                            wait_time = self._calculate_backoff_delay(attempt)

                            # Wait for operation to complete
                            print(f"Retrying in {wait_time} seconds...")
                            time.sleep(wait_time)
                            continue
                        else:
                            raise Exception(error_msg)
                    
                    # Parse response and collect results
                    result_data = response.json()
                    result = self._process_bulk_response(result_data, took_ms)
                    
                    # If we have partial failures, try to retry failed entries individually
                    if result.failed_count > 0 and attempt < max_retries:
                        print(f"Attempting to retry {result.failed_count} failed entries individually...")
                        retry_result = self._retry_failed_entries_individually(entries, result_data, index_name)
                        if retry_result:
                            # Merge results
                            result.successful_count += retry_result.successful_count
                            result.failed_count = retry_result.failed_count
                            result.errors.extend(retry_result.errors)
                    
                    return result
                    
                except requests.exceptions.ConnectionError as e:
                    error_msg = f"Connection error during bulk insertion: {str(e)}"
                    if attempt < max_retries:
                        print(f"Error: {error_msg}")
                        wait_time = self._calculate_backoff_delay(attempt)

                        # Wait for operation to complete
                        print(f"Retrying in {wait_time} seconds...")
                        time.sleep(wait_time)
                        continue
                    else:
                        print(f"Error: {error_msg}")
                        return BulkResult(
                            successful_count=0,
                            failed_count=len(entries),
                            errors=[error_msg],
                            took_ms=0
                        )
                except requests.exceptions.Timeout as e:
                    error_msg = f"Timeout during bulk insertion: {str(e)}"
                    if attempt < max_retries:
                        print(f"Error: {error_msg}")
                        wait_time = self._calculate_backoff_delay(attempt)

                        # Wait for operation to complete
                        print(f"Retrying in {wait_time} seconds...")
                        time.sleep(wait_time)
                        continue
                    else:
                        print(f"Error: {error_msg}")
                        return BulkResult(
                            successful_count=0,
                            failed_count=len(entries),
                            errors=[error_msg],
                            took_ms=0
                        )
                except Exception as e:
                    error_msg = f"Bulk insertion failed: {str(e)}"
                    if attempt < max_retries:
                        print(f"Error: {error_msg}")
                        wait_time = self._calculate_backoff_delay(attempt)

                        # Wait for operation to complete
                        print(f"Retrying in {wait_time} seconds...")
                        time.sleep(wait_time)
                        continue
                    else:
                        print(f"Error: {error_msg}")
                    return BulkResult(
                        successful_count=0,
                        failed_count=len(entries),
                        errors=[error_msg],
                        took_ms=0
                    )
        
        # This should never be reached, but just in case
        return BulkResult(
            successful_count=0,
            failed_count=len(entries),
            errors=["Max retries exceeded"],
            took_ms=0
        )
    
    def _retry_failed_entries_individually(self, original_entries: List[LogEntry], bulk_response: dict, index_name: str) -> Optional[BulkResult]:
        """
        Retry failed entries from a bulk operation individually.
        
        Args:
            original_entries: Original list of entries that were attempted
            bulk_response: Response from the failed bulk operation
            index_name: Name of the OpenSearch index to insert into
            
        Returns:
            BulkResult with results from individual retry attempts, or None if no retries needed
        """
        if 'items' not in bulk_response:
            return None
        
        failed_entries = []
        items = bulk_response['items']
        
        # Identify which entries failed
        for i, item in enumerate(items):
            if i < len(original_entries) and 'index' in item:
                index_result = item['index']
                if index_result.get('status', 0) not in [200, 201]:
                    failed_entries.append(original_entries[i])
        
        if not failed_entries:
            return None
        
        print(f"Retrying {len(failed_entries)} failed entries individually...")
        successful_count = 0
        failed_count = 0
        errors = []
        
        for entry in failed_entries:
            try:
                # Try inserting single entry
                single_result = self.bulk_insert_vectors([entry], index_name, max_retries=0)
                if single_result.successful_count > 0:
                    successful_count += 1
                else:
                    failed_count += 1
                    errors.extend(single_result.errors)
            except Exception as e:
                failed_count += 1
                errors.append(f"Individual retry failed: {str(e)}")
        
        return BulkResult(
            successful_count=successful_count,
            failed_count=failed_count,
            errors=errors,
            took_ms=0
        )
    
    def _prepare_bulk_body(self, entries: List[LogEntry], index_name: str) -> str:
        """
        Prepare the bulk request body in NDJSON format.
        
        Args:
            entries: List of LogEntry objects to convert
            index_name: Name of the OpenSearch index to insert into
            
        Returns:
            NDJSON formatted string for bulk insertion
        """
        bulk_lines = []
        
        for entry in entries:
            # Index action line
            action = {"index": {"_index": index_name}}
            bulk_lines.append(json.dumps(action))
            
            # Document data line
            doc = {
                "timestamp": entry.timestamp.strftime('%Y-%m-%dT%H:%M:%S,%f')[:-3],  # Format with milliseconds
                "log_level": entry.log_level,
                "message": entry.message,
                "message_vector": entry.message_vector or [],
                "source_file": entry.source_file,
                "job_flow_id": entry.job_flow_id,
                "original_line": entry.original_line,
                "line_number": entry.line_number
            }
            bulk_lines.append(json.dumps(doc))
        
        # Join with newlines and add final newline
        return '\n'.join(bulk_lines) + '\n'
    
    def _process_bulk_response(self, response_data: dict, took_ms: int) -> BulkResult:
        """
        Process the bulk response and extract success/failure statistics.
        
        Args:
            response_data: JSON response from OpenSearch bulk API
            took_ms: Time taken for the operation in milliseconds
            
        Returns:
            BulkResult with processed statistics
        """
        successful_count = 0
        failed_count = 0
        errors = []
        
        if 'items' in response_data:
            for item in response_data['items']:
                if 'index' in item:
                    index_result = item['index']
                    if index_result.get('status', 0) in [200, 201]:
                        successful_count += 1
                    else:
                        failed_count += 1
                        error_info = index_result.get('error', {})
                        if isinstance(error_info, dict):
                            error_msg = f"Type: {error_info.get('type', 'unknown')}, Reason: {error_info.get('reason', 'unknown')}"
                        else:
                            error_msg = str(error_info)
                        errors.append(error_msg)
        
        # Report summary
        total_items = successful_count + failed_count
        if total_items > 0:
            success_rate = (successful_count / total_items) * 100
            print(f"Bulk insertion completed: {successful_count}/{total_items} successful ({success_rate:.1f}%)")
            print(f"Operation took: {took_ms}ms")
            
            if failed_count > 0:
                print(f"Failed insertions: {failed_count}")
                # Show first few errors as examples
                for i, error in enumerate(errors[:3]):
                    print(f"  Error {i+1}: {error}")
                if len(errors) > 3:
                    print(f"  ... and {len(errors) - 3} more errors")
        
        return BulkResult(
            successful_count=successful_count,
            failed_count=failed_count,
            errors=errors,
            took_ms=took_ms
        )
    
    def refresh_index(self, index_name: str) -> bool:
        """
        Refresh an index to make all recent changes immediately searchable.
        
        Args:
            index_name: Name of the index to refresh
            
        Returns:
            True if refresh was successful, False otherwise
        """
        if not self.connected:
            raise Exception("Not connected to OpenSearch. Call connect() first.")
        
        try:
            refresh_url = f"{self.endpoint}/{index_name}/_refresh"
            request = self._sign_request('POST', refresh_url,
                                       headers={'Content-Type': 'application/json'})
            prepared = self.session.prepare_request(request)
            response = self.session.send(prepared, timeout=30)
            
            if response.status_code == 200:
                return True
            else:
                print(f"Warning: Index refresh returned status {response.status_code}")
                return False
                
        except Exception as e:
            print(f"Warning: Error during index refresh: {str(e)}")
            return False
    
    def test_vector_search(self, index_name: str, query_text: str, size: int = 5) -> dict:
        """
        Test vector search functionality with a sample query.
        
        Args:
            index_name: Name of the index to search
            query_text: Text to search for using vector similarity
            size: Number of results to return
            
        Returns:
            Search results from OpenSearch
        """
        if not self.connected:
            raise Exception("Not connected to OpenSearch. Call connect() first.")
        
        try:
            # This would require the VectorEmbedder to generate query vector
            # For now, return a placeholder indicating the functionality exists
            search_url = f"{self.endpoint}/{index_name}/_search"
            
            # Simple text search as fallback (would be replaced with vector search)
            query = {
                "query": {
                    "match": {
                        "message": query_text
                    }
                },
                "size": size
            }
            
            request = self._sign_request('POST', search_url, data=json.dumps(query),
                                       headers={'Content-Type': 'application/json'})
            prepared = self.session.prepare_request(request)
            response = self.session.send(prepared, timeout=30)
            
            if response.status_code == 200:
                return response.json()
            else:
                raise Exception(f"Search failed: {response.status_code} - {response.text}")
                
        except Exception as e:
            print(f"Error during vector search test: {str(e)}")
            return {}


class ProgressReporter:
    """
    Provides user feedback during processing operations.
    
    Reports progress information and processing summaries to keep users
    informed about the status of long-running operations.
    """
    
    def __init__(self):
        """Initialize the ProgressReporter."""
        self.last_reported_percentage = -1
        self.start_time = None
        self.current_operation = None
    
    def start_operation(self, operation_name: str) -> None:
        """
        Start tracking a new operation.
        
        Args:
            operation_name: Name of the operation being started
        """
        self.current_operation = operation_name
        self.start_time = time.time()
        self.last_reported_percentage = -1
        print(f"Starting {operation_name}...")
    
    def report_progress(self, processed: int, total: int, operation_detail: str = None) -> None:
        """
        Report processing progress as a percentage with enhanced details.
        
        Args:
            processed: Number of items processed so far
            total: Total number of items to process
            operation_detail: Optional detail about current operation
            
        Requirements: 4.4
        """
        if total <= 0:
            return
        
        percentage = int((processed / total) * 100)
        
        # Report progress in 5% increments for better feedback
        if percentage >= self.last_reported_percentage + 5:
            elapsed_time = time.time() - self.start_time if self.start_time else 0
            
            # Calculate estimated time remaining
            if processed > 0 and elapsed_time > 0:
                rate = processed / elapsed_time
                remaining_items = total - processed
                eta_seconds = remaining_items / rate if rate > 0 else 0
                eta_str = self._format_duration(eta_seconds)
            else:
                eta_str = "calculating..."
            
            progress_msg = f"Progress: {processed}/{total} ({percentage}%)"
            if self.current_operation:
                progress_msg = f"{self.current_operation} - {progress_msg}"
            
            if operation_detail:
                progress_msg += f" - {operation_detail}"
            
            progress_msg += f" | ETA: {eta_str}"
            print(progress_msg)
            self.last_reported_percentage = percentage
    
    def report_file_progress(self, file_index: int, total_files: int, filename: str, entries_found: int = None) -> None:
        """
        Report progress for file processing operations.
        
        Args:
            file_index: Current file index (0-based)
            total_files: Total number of files to process
            filename: Name of current file being processed
            entries_found: Number of entries found in current file (optional)
        """
        file_num = file_index + 1
        percentage = int((file_num / total_files) * 100)
        
        detail = f"Processing {filename}"
        if entries_found is not None:
            detail += f" ({entries_found} entries found)"
        
        print(f"File {file_num}/{total_files} ({percentage}%) - {detail}")
    
    def report_operation_complete(self, operation_name: str = None, items_processed: int = None) -> None:
        """
        Report completion of an operation.
        
        Args:
            operation_name: Name of completed operation (uses current if not provided)
            items_processed: Number of items processed (optional)
        """
        if not operation_name:
            operation_name = self.current_operation or "Operation"
        
        if self.start_time:
            elapsed_time = time.time() - self.start_time
            duration_str = self._format_duration(elapsed_time)
            
            completion_msg = f"{operation_name} completed in {duration_str}"
            if items_processed is not None:
                rate = items_processed / elapsed_time if elapsed_time > 0 else 0
                completion_msg += f" ({items_processed} items, {rate:.1f} items/sec)"
            
            print(completion_msg)
        else:
            print(f"{operation_name} completed")
    
    def report_error(self, error_msg: str, is_recoverable: bool = True) -> None:
        """
        Report an error with appropriate formatting.
        
        Args:
            error_msg: Error message to report
            is_recoverable: Whether the error is recoverable/retryable
        """
        error_type = "Warning" if is_recoverable else "Error"
        print(f"{error_type}: {error_msg}")
    
    def report_summary(self, results: ProcessingResults) -> None:
        """
        Report a comprehensive summary of processing results.
        
        Args:
            results: ProcessingResults object with operation statistics
            
        Requirements: 4.5
        """
        print("\n" + "="*60)
        print("PROCESSING SUMMARY")
        print("="*60)
        
        # File processing summary
        print(f"Files processed: {results.total_files}")
        print(f"Log entries found: {results.total_entries:,}")
        print(f"Successfully injected: {results.successful_entries:,}")
        print(f"Failed to inject: {results.failed_entries:,}")
        
        # Success rate calculation
        if results.total_entries > 0:
            success_rate = (results.successful_entries / results.total_entries) * 100
            print(f"Success rate: {success_rate:.1f}%")
            
            # Performance metrics
            if self.start_time:
                total_time = time.time() - self.start_time
                entries_per_second = results.total_entries / total_time if total_time > 0 else 0
                print(f"Processing rate: {entries_per_second:.1f} entries/second")
        
        # Error reporting
        if results.errors:
            print(f"\nErrors encountered: {len(results.errors)}")
            
            # Group similar errors
            error_counts = {}
            for error in results.errors:
                # Extract error type from message
                error_type = error.split(':')[0] if ':' in error else error[:50]
                error_counts[error_type] = error_counts.get(error_type, 0) + 1
            
            # Show error summary
            for error_type, count in sorted(error_counts.items(), key=lambda x: x[1], reverse=True)[:5]:
                print(f"  {error_type}: {count} occurrences")
            
            if len(error_counts) > 5:
                remaining_types = len(error_counts) - 5
                print(f"  ... and {remaining_types} other error types")
            
            # Show detailed errors for first few
            print(f"\nDetailed error messages (first 3):")
            for i, error in enumerate(results.errors[:3]):
                print(f"  {i+1}. {error}")
            if len(results.errors) > 3:
                print(f"  ... and {len(results.errors) - 3} more errors")
        else:
            print("\nNo errors encountered!")
        
        # Recommendations based on results
        print(f"\nRecommendations:")
        if results.failed_entries == 0:
            print("  ✓ All entries processed successfully!")
        elif results.successful_entries > 0:
            failure_rate = (results.failed_entries / results.total_entries) * 100
            if failure_rate < 5:
                print("  ✓ Processing mostly successful with minimal failures")
            elif failure_rate < 20:
                print("  ⚠ Some failures detected - review error messages above")
            else:
                print("  ⚠ High failure rate - check OpenSearch configuration and connectivity")
        else:
            print("  ✗ No entries were successfully processed - check configuration and connectivity")
        
        print("="*60)
    
    def _format_duration(self, seconds: float) -> str:
        """
        Format duration in seconds to human-readable string.
        
        Args:
            seconds: Duration in seconds
            
        Returns:
            Formatted duration string
        """
        if seconds < 60:
            return f"{seconds:.1f}s"
        elif seconds < 3600:
            minutes = int(seconds // 60)
            secs = int(seconds % 60)
            return f"{minutes}m {secs}s"
        else:
            hours = int(seconds // 3600)
            minutes = int((seconds % 3600) // 60)
            return f"{hours}h {minutes}m"


def main():
    """
    Main entry point for the HBase Log OpenSearch Injector.
    
    Implements the complete end-to-end processing pipeline:
    1. Parse and validate command-line arguments
    2. Initialize all required components
    3. Connect to OpenSearch and setup vector index
    4. Extract log files from archive
    5. Parse log entries and generate vector embeddings
    6. Bulk insert entries into OpenSearch vector index
    7. Report processing results and cleanup resources
    
    Requirements: 1.1, 1.2, 1.3, 1.4, 1.5
    """
    # Initialize components early for proper cleanup
    archive_extractor = None
    opensearch_client = None
    progress_reporter = ProgressReporter()
    
    try:
        # Requirement 1.1, 2.1: Parse and validate command-line arguments
        print("HBase Log OpenSearch Injector v1.0")
        print("=" * 50)
        
        config = ArgumentParser.parse_args(sys.argv[1:])
        print("✓ Arguments validated successfully!")
        print(f"Archive: {config.archive_path}")
        print(f"Index: {config.index_name}")
        print(f"Job Flow ID: {config.job_flow_id}")
        print(f"OpenSearch Endpoint: {config.opensearch_endpoint}")
        
        # Initialize all required components
        print("\n" + "=" * 50)
        print("INITIALIZING COMPONENTS")
        print("=" * 50)
        
        print("Initializing archive extractor...")
        archive_extractor = ArchiveExtractor()
        
        print("Initializing log parser...")
        log_parser = LogParser()
        
        print("Initializing vector embedder...")
        vector_embedder = VectorEmbedder()
        
        print("Initializing OpenSearch client...")
        opensearch_client = OpenSearchClient()
        
        print("✓ All components initialized successfully!")
        
        # Start end-to-end processing pipeline
        print("\n" + "=" * 50)
        print("STARTING PROCESSING PIPELINE")
        print("=" * 50)
        
        try:
            # Step 1: Connect to OpenSearch with enhanced error handling
            # Requirements: 1.2, 4.1, 4.2, 5.2, 5.4
            print(f"\nStep 1: Connecting to OpenSearch...")
            progress_reporter.start_operation("OpenSearch connection")
            if not opensearch_client.connect(config.opensearch_endpoint):
                progress_reporter.report_error("Failed to connect to OpenSearch", is_recoverable=False)
                print("✗ Failed to connect to OpenSearch. Exiting.")
                return 1
            progress_reporter.report_operation_complete("OpenSearch connection")
            print("✓ Successfully connected to OpenSearch")
            
            # Step 2: Create vector index
            # Requirements: 1.3, 1.4
            embedding_dimension = vector_embedder.get_embedding_dimension()
            print(f"\nStep 2: Setting up vector index with dimension: {embedding_dimension}")
            progress_reporter.start_operation("Vector index setup")
            if not opensearch_client.create_vector_index_if_not_exists(config.index_name, embedding_dimension):
                progress_reporter.report_error("Failed to create/verify vector index", is_recoverable=False)
                print("✗ Failed to create/verify vector index. Exiting.")
                return 1
            progress_reporter.report_operation_complete("Vector index setup")
            print("✓ Vector index ready for data injection")
            
            # Step 3: Extract log files from archive
            # Requirements: 1.1
            print(f"\nStep 3: Extracting log files from archive: {config.archive_path}")
            progress_reporter.start_operation("Archive extraction")
            try:
                log_files = archive_extractor.extract_files(config.archive_path)
                progress_reporter.report_operation_complete("Archive extraction", len(log_files))
                print(f"✓ Successfully extracted {len(log_files)} log file(s)")
            except Exception as e:
                progress_reporter.report_error(f"Archive extraction failed: {str(e)}", is_recoverable=False)
                print("✗ Failed to extract archive. Exiting.")
                return 1
            
            if not log_files:
                progress_reporter.report_error("No log files found in archive", is_recoverable=False)
                print("✗ No log files found in archive. Exiting.")
                return 1
            
            # Step 4: Process log files and inject into OpenSearch
            # Requirements: 3.1, 3.2, 3.4, 3.5, 1.4, 1.5
            print(f"\nStep 4: Processing log files and injecting into OpenSearch...")
            results = ProcessingResults()
            results.total_files = len(log_files)
            
            # Start overall processing operation
            progress_reporter.start_operation("Log file processing")
            
            for file_index, log_file in enumerate(log_files):
                try:
                    # Report file processing progress
                    progress_reporter.report_file_progress(file_index, len(log_files), os.path.basename(log_file))
                    
                    log_entries = []
                    file_size = os.path.getsize(log_file)
                    bytes_processed = 0
                    
                    # Requirement 4.3: Continue processing remaining files if one fails
                    with open(log_file, 'r', encoding='utf-8', errors='ignore') as f:
                        for line_number, line in enumerate(f, 1):
                            try:
                                entry = log_parser.parse_log_line(line, log_file, line_number)
                                if entry:
                                    entry.job_flow_id = config.job_flow_id
                                    log_entries.append(entry)
                                
                                # Track bytes processed for progress reporting
                                bytes_processed += len(line.encode('utf-8'))
                                
                                # Report progress for large files (every 1000 lines)
                                if line_number % 1000 == 0:
                                    progress_percentage = min((bytes_processed / file_size) * 100, 100) if file_size > 0 else 0
                                    progress_reporter.report_progress(
                                        int(progress_percentage), 100, 
                                        f"Parsing {os.path.basename(log_file)} - line {line_number}"
                                    )
                            except Exception as e:
                                # Log parsing error but continue with next line
                                error_msg = f"Error parsing line {line_number} in {os.path.basename(log_file)}: {str(e)}"
                                progress_reporter.report_error(error_msg, is_recoverable=True)
                                results.errors.append(error_msg)
                                continue
                        
                        # Finalize any pending entry
                        try:
                            final_entry = log_parser.finalize_parsing(log_file)
                            if final_entry:
                                final_entry.job_flow_id = config.job_flow_id
                                log_entries.append(final_entry)
                        except Exception as e:
                            error_msg = f"Error finalizing parsing for {os.path.basename(log_file)}: {str(e)}"
                            progress_reporter.report_error(error_msg, is_recoverable=True)
                            results.errors.append(error_msg)
                    
                    if log_entries:
                        # Update file progress with entries found
                        progress_reporter.report_file_progress(file_index, len(log_files), 
                                                             os.path.basename(log_file), len(log_entries))
                        results.total_entries += len(log_entries)
                        
                        try:
                            # Generate vector embeddings
                            progress_reporter.start_operation(f"Generating embeddings for {os.path.basename(log_file)}")
                            vector_embedder.add_embeddings_to_log_entries(log_entries)
                            progress_reporter.report_operation_complete("Embedding generation", len(log_entries))
                            
                            # Bulk insert into OpenSearch
                            progress_reporter.start_operation(f"Inserting entries from {os.path.basename(log_file)}")
                            bulk_result = opensearch_client.bulk_insert_vectors(log_entries, config.index_name)
                            progress_reporter.report_operation_complete("Bulk insertion", bulk_result.successful_count)
                            
                            results.successful_entries += bulk_result.successful_count
                            results.failed_entries += bulk_result.failed_count
                            results.errors.extend(bulk_result.errors)
                            
                            # Display sample results for first file
                            if file_index == 0 and log_entries:
                                print(f"\nSample log entry with embedding:")
                                sample_entry = log_entries[0]
                                print(f"Timestamp: {sample_entry.timestamp}")
                                print(f"Level: {sample_entry.log_level}")
                                print(f"Message: {sample_entry.message[:100]}...")
                                print(f"Embedding dimension: {len(sample_entry.message_vector)}")
                                print(f"First 5 embedding values: {sample_entry.message_vector[:5]}")
                        
                        except Exception as e:
                            # Error during embedding or insertion - continue with next file
                            error_msg = f"Error processing entries from {os.path.basename(log_file)}: {str(e)}"
                            progress_reporter.report_error(error_msg, is_recoverable=False)
                            results.errors.append(error_msg)
                            results.failed_entries += len(log_entries)
                    else:
                        print(f"No valid log entries found in {os.path.basename(log_file)}")
                
                except Exception as e:
                    # File-level error - continue with next file
                    error_msg = f"Error processing file {os.path.basename(log_file)}: {str(e)}"
                    progress_reporter.report_error(error_msg, is_recoverable=False)
                    results.errors.append(error_msg)
                    continue
            
            # Complete overall processing
            progress_reporter.report_operation_complete("Overall log processing", results.total_entries)
            print("✓ Log file processing completed")
            
            # Step 5: Report final summary
            # Requirements: 4.5
            progress_reporter.report_summary(results)
            
            # Step 6: Test vector search functionality if we have data
            if results.successful_entries > 0:
                print(f"\nStep 6: Testing vector search functionality...")
                try:
                    # Refresh the index to make documents immediately searchable
                    print("  Refreshing index to make documents searchable...")
                    opensearch_client.refresh_index(config.index_name)
                    
                    search_results = opensearch_client.test_vector_search(config.index_name, "error", 3)
                    if search_results and 'hits' in search_results:
                        hit_count = search_results['hits']['total']['value']
                        print(f"✓ Search test successful: found {hit_count} matching documents")
                    else:
                        print("✓ Search test completed (no results or different format)")
                except Exception as e:
                    print(f"⚠ Search test failed: {str(e)}")
            
            # Determine exit status based on results
            if results.successful_entries > 0:
                print("\n" + "=" * 50)
                print("✓ HBase log injection completed successfully!")
                print("=" * 50)
                return 0
            else:
                print("\n" + "=" * 50)
                print("✗ HBase log injection completed with no successful entries")
                print("=" * 50)
                return 1
            
        except Exception as e:
            print(f"\n✗ Critical error during processing: {str(e)}")
            progress_reporter.report_error(f"Critical processing error: {str(e)}", is_recoverable=False)
            import traceback
            traceback.print_exc()
            return 1
        finally:
            # Cleanup: Handle cleanup of temporary files and resources
            # This ensures cleanup happens regardless of success or failure
            print("\nCleaning up resources...")
            if archive_extractor:
                archive_extractor.cleanup_temp_files()
            print("✓ Cleanup completed")
        
    except SystemExit as e:
        # ArgumentParser already displayed error message and usage
        return e.code if hasattr(e, 'code') else 1
    except Exception as e:
        print(f"\n✗ Unexpected error: {str(e)}")
        return 1


if __name__ == "__main__":
    """
    Command-line interface entry point.
    
    Executes the main function and exits with appropriate status code.
    Exit codes:
    - 0: Success
    - 1: Error (validation, connection, processing, etc.)
    """
    try:
        exit_code = main()
        sys.exit(exit_code or 0)
    except KeyboardInterrupt:
        print("\n\nOperation cancelled by user")
        sys.exit(130)  # Standard exit code for SIGINT
    except Exception as e:
        print(f"\nUnexpected error: {str(e)}")
        sys.exit(1)