#!/bin/bash
#
# Automated HBase Log Processing Script
# This script automates the processing of HBase logs, HBCK reports, path scans, and metadata
#
# Usage:
#   ./automated-log-processing.sh [OPTIONS]
#
# Options:
#   --job-flow-id <id>         EMR job flow ID (required)
#   --stack-name <name>        CloudFormation stack name (default: HBaseLogAnalysis-dev)
#   --region <region>          AWS region (default: us-east-1)
#   --data-dir <path>          Directory containing data files (default: /tmp/hbase-log-analysis)
#   --collect-from-s3          Collect logs from S3 before processing
#   --s3-log-bucket <bucket>   S3 bucket path for EMR logs (required if --collect-from-s3)
#   --skip-deps                Skip Python dependencies installation
#   --skip-verification        Skip data verification step
#   --help                     Show this help message
#

set -e  # Exit on error

# Resource limits to prevent system exhaustion
ulimit -v 8388608  # 8GB virtual memory limit
ulimit -f 10485760 # 10GB max file size (in 1KB blocks)

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Default values
STACK_NAME="dev-hbase-log-analysis"
AWS_REGION="us-east-1"
DATA_DIR="/tmp/hbase-log-analysis"
JOB_FLOW_ID=""
COLLECT_FROM_S3=false
S3_LOG_BUCKET=""
SKIP_DEPS=false
SKIP_VERIFICATION=false
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Function to print colored output
print_info() {
    echo -e "${BLUE}ℹ ${NC}$1"
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}⚠${NC} $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

print_header() {
    echo ""
    echo -e "${BLUE}═══════════════════════════════════════════════════════════${NC}"
    echo -e "${BLUE}  $1${NC}"
    echo -e "${BLUE}═══════════════════════════════════════════════════════════${NC}"
    echo ""
}

# Function to run Python script with automatic batch size retry on 413 errors
# Usage: run_with_batch_retry <script_path> <arg1> <arg2> ... [batch_size]
run_with_batch_retry() {
    local script="$1"
    shift
    local args=("$@")
    local batch_sizes=(1000 500 250 100 50)
    local temp_output
    temp_output=$(mktemp)
    
    for batch_size in "${batch_sizes[@]}"; do
        print_info "Attempting with batch size: $batch_size"
        
        # Run the script and capture output
        if python3 "$script" "${args[@]}" "$batch_size" > "$temp_output" 2>&1; then
            cat "$temp_output"
            rm -f "$temp_output"
            return 0
        else
            local exit_code=$?
            cat "$temp_output"
            
            # Check if error is 413 (Request Entity Too Large)
            if grep -q "413" "$temp_output" || grep -q "Request size exceeded" "$temp_output"; then
                print_warning "Batch size $batch_size too large (413 error), retrying with smaller batch..."
                continue
            else
                # Different error, don't retry
                rm -f "$temp_output"
                return $exit_code
            fi
        fi
    done
    
    # All batch sizes failed
    print_error "Failed with all batch sizes"
    rm -f "$temp_output"
    return 1
}

# Function to show usage
show_usage() {
    cat << EOF
Automated HBase Log Processing Script

Usage:
  $0 [OPTIONS]

Options:
  --job-flow-id <id>         EMR job flow ID (required)
  --stack-name <name>        CloudFormation stack name (default: HBaseLogAnalysis-dev)
  --region <region>          AWS region (default: us-east-1)
  --data-dir <path>          Directory containing data files (default: /tmp/hbase-log-analysis)
  --collect-from-s3          Collect logs from S3 before processing
  --s3-log-bucket <bucket>   S3 bucket path for EMR logs (required if --collect-from-s3)
  --skip-deps                Skip Python dependencies installation
  --skip-verification        Skip data verification step
  --help                     Show this help message

Examples:
  # Process all files for job flow j-1234567890ABC
  $0 --job-flow-id j-1234567890ABC

  # Process with custom stack and region
  $0 --job-flow-id j-1234567890ABC --stack-name MyStack --region us-west-2

  # Process files from custom directory
  $0 --job-flow-id j-1234567890ABC --data-dir /home/ec2-user/hbase-log-analysis

  # Collect from S3 and process automatically
  $0 --job-flow-id j-1234567890ABC --collect-from-s3 --s3-log-bucket s3://amzn-s3-demo-bucket/elasticmapreduce

  # Collect from S3 to custom directory
  $0 --job-flow-id j-1234567890ABC --collect-from-s3 --s3-log-bucket s3://amzn-s3-demo-bucket/elasticmapreduce --data-dir /data/collected-logs

Expected Directory Structure:
  - diagnostics/hbck_report.txt                (HBCK report)
  - diagnostics/hbase_rootdir_paths.txt        (HDFS path scan)
  - diagnostics/hbase_meta.txt                 (HBase metadata)
  - logs/nodes/<instance-id>/applications/hbase/*.log*  (HBase logs)

EOF
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --job-flow-id)
            JOB_FLOW_ID="$2"
            shift 2
            ;;
        --stack-name)
            STACK_NAME="$2"
            shift 2
            ;;
        --region)
            AWS_REGION="$2"
            shift 2
            ;;
        --data-dir)
            DATA_DIR="$2"
            shift 2
            ;;
        --collect-from-s3)
            COLLECT_FROM_S3=true
            shift
            ;;
        --s3-log-bucket)
            S3_LOG_BUCKET="$2"
            shift 2
            ;;
        --skip-deps)
            SKIP_DEPS=true
            shift
            ;;
        --skip-verification)
            SKIP_VERIFICATION=true
            shift
            ;;
        --help)
            show_usage
            exit 0
            ;;
        *)
            print_error "Unknown option: $1"
            show_usage
            exit 1
            ;;
    esac
done

# Validate required parameters
if [ -z "$JOB_FLOW_ID" ]; then
    print_error "Job flow ID is required. Use --job-flow-id option."
    echo ""
    show_usage
    exit 1
fi

if [ "$COLLECT_FROM_S3" = true ] && [ -z "$S3_LOG_BUCKET" ]; then
    print_error "S3 log bucket is required when --collect-from-s3 is specified."
    echo ""
    show_usage
    exit 1
fi

print_header "HBase Log Processing - Automated Workflow"

print_info "Configuration:"
print_info "  Job Flow ID: $JOB_FLOW_ID"
print_info "  Stack Name: $STACK_NAME"
print_info "  AWS Region: $AWS_REGION"
print_info "  Data Directory: $DATA_DIR"
print_info "  Collect from S3: $COLLECT_FROM_S3"
if [ "$COLLECT_FROM_S3" = true ]; then
    print_info "  S3 Log Bucket: $S3_LOG_BUCKET"
fi
print_info "  Skip Dependencies: $SKIP_DEPS"
print_info "  Skip Verification: $SKIP_VERIFICATION"
echo ""

# Step 1: Install Python dependencies
if [ "$SKIP_DEPS" = false ]; then
    print_header "Step 1: Installing Python Dependencies"
    
    print_info "Verifying Python version..."
    PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
    print_info "Python version: $PYTHON_VERSION"
    
    print_info "Upgrading pip..."
    python3 -m pip install --upgrade pip --user
    
    print_info "Installing required packages..."
    # Install packages individually since there's no requirements.txt for scripts
    pip3 install --user boto3 opensearch-py sentence-transformers torch numpy requests
    
    print_info "Verifying installations..."
    if python3 -c "import boto3, opensearchpy, sentence_transformers, torch, numpy, requests" 2>/dev/null; then
        print_success "All Python packages installed successfully"
    else
        print_warning "Some packages may not be installed correctly"
        print_info "Continuing with processing..."
    fi
else
    print_info "Skipping Python dependencies installation"
fi

# Step 0: Collect logs from S3 (if requested)
if [ "$COLLECT_FROM_S3" = true ]; then
    print_header "Step 0: Collecting Logs from S3"
    
    print_info "Collecting logs from S3 bucket: $S3_LOG_BUCKET"
    print_info "Job Flow ID: $JOB_FLOW_ID"
    print_info "Output directory: $DATA_DIR"
    
    # Create collection directory
    COLLECTION_DIR="$DATA_DIR/collected-logs-$JOB_FLOW_ID"
    
    # Run the EMR log collection script
    python3 "$PROJECT_ROOT/scripts/utilities/emr_log_collection/collect_emr_logs.py" \
        --job-flow-id "$JOB_FLOW_ID" \
        --s3-bucket "$S3_LOG_BUCKET" \
        --output-dir "$DATA_DIR" \
        --combine-regionservers && {
        print_success "Logs collected successfully from S3"
        
        # Update DATA_DIR to point to collected logs directory
        if [ -d "$COLLECTION_DIR" ]; then
            DATA_DIR="$COLLECTION_DIR"
            print_info "Updated data directory to: $DATA_DIR"
        else
            print_warning "Collection directory not found, using original data directory"
        fi
    } || {
        print_error "Failed to collect logs from S3"
        print_info "Please check your S3 bucket path and AWS credentials"
        exit 1
    }
    
    echo ""
fi

# Step 2: Get OpenSearch endpoint
print_header "Step 2: Retrieving OpenSearch Domain Endpoint"

print_info "Querying CloudFormation stack: $STACK_NAME"
OPENSEARCH_ENDPOINT=$(aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$AWS_REGION" \
    --query 'Stacks[0].Outputs[?OutputKey==`OpenSearchDomainEndpoint`].OutputValue' \
    --output text 2>/dev/null) || {
    print_error "Failed to retrieve OpenSearch domain endpoint from CloudFormation"
    print_info "Make sure the stack '$STACK_NAME' exists in region '$AWS_REGION'"
    exit 1
}

if [ -z "$OPENSEARCH_ENDPOINT" ]; then
    print_error "OpenSearch endpoint is empty"
    exit 1
fi

# Add https:// prefix if not present
if [[ ! "$OPENSEARCH_ENDPOINT" =~ ^https:// ]]; then
    OPENSEARCH_ENDPOINT="https://$OPENSEARCH_ENDPOINT"
fi

print_success "OpenSearch Endpoint: $OPENSEARCH_ENDPOINT"

# Step 3: Check for data files
print_header "Step 3: Checking Data Files"

# Function to find file in both flat and hierarchical structures
find_file() {
    local filename="$1"
    local description="$2"
    
    # Check flat structure first (direct in DATA_DIR)
    if [ -f "$DATA_DIR/$filename" ]; then
        echo "$DATA_DIR/$filename"
        return 0
    fi
    
    # Check hierarchical structure (EMR wizard format)
    case "$filename" in
        "hbase_logs")
            # Check for unified nodes directory (new format - PRIORITY)
            if [ -d "$DATA_DIR/logs/nodes" ]; then
                # Verify it contains HBase logs
                if find "$DATA_DIR/logs/nodes" -name "hbase-hbase-*.log*" -type f 2>/dev/null | grep -q .; then
                    echo "$DATA_DIR/logs/nodes"
                    return 0
                fi
            fi
            # Check for legacy master directory
            if [ -d "$DATA_DIR/logs/master" ]; then
                if find "$DATA_DIR/logs/master" -name "hbase-hbase-master-*.log*" -type f 2>/dev/null | grep -q .; then
                    echo "$DATA_DIR/logs/master"
                    return 0
                fi
            fi
            # Check for legacy regionserver directory
            if [ -d "$DATA_DIR/logs/regionserver" ]; then
                if find "$DATA_DIR/logs/regionserver" -name "hbase-hbase-regionserver-*.log*" -type f 2>/dev/null | grep -q .; then
                    echo "$DATA_DIR/logs/regionserver"
                    return 0
                fi
            fi
            # Check for tar.gz archives (legacy format)
            if [ -f "$DATA_DIR/hbase_master_log.tar.gz" ] || [ -f "$DATA_DIR/hbase_regionserver_log.tar.gz" ]; then
                echo "$DATA_DIR"
                return 0
            fi
            ;;
        "hbck_report.txt"|"hbase_rootdir_paths.txt"|"hbase_meta.txt")
            if [ -f "$DATA_DIR/diagnostics/$filename" ]; then
                echo "$DATA_DIR/diagnostics/$filename"
                return 0
            fi
            ;;
    esac
    
    return 1
}

# Display file structure information
print_info "Checking data directory: $DATA_DIR"
if [ -d "$DATA_DIR/logs" ] || [ -d "$DATA_DIR/diagnostics" ]; then
    print_info "Detected EMR collection structure"
    print_info "Structure:"
    print_info "  • diagnostics/ - HBCK, meta, paths"
    if [ -d "$DATA_DIR/logs/nodes" ]; then
        print_info "  • logs/nodes/ - HBase logs (unified structure)"
        # Count master and regionserver logs
        master_count=$(find "$DATA_DIR/logs/nodes" -name "hbase-hbase-master-*.log*" -type f 2>/dev/null | wc -l)
        rs_count=$(find "$DATA_DIR/logs/nodes" -name "hbase-hbase-regionserver-*.log*" -type f 2>/dev/null | wc -l)
        print_info "    - Master logs: $master_count files"
        print_info "    - RegionServer logs: $rs_count files"
    elif [ -d "$DATA_DIR/logs/master" ] || [ -d "$DATA_DIR/logs/regionserver" ]; then
        print_info "  • logs/master/ - HBase master logs (legacy)"
        print_info "  • logs/regionserver/ - HBase regionserver logs (legacy)"
    fi
fi

declare -A FILES=(
    ["hbase_logs"]="HBase logs (master and regionserver)"
    ["hbck_report.txt"]="HBCK report"
    ["hbase_rootdir_paths.txt"]="HDFS path scan"
    ["hbase_meta.txt"]="HBase metadata"
)

FOUND_FILES=()
MISSING_FILES=()
declare -A FILE_PATHS=()

for file in "${!FILES[@]}"; do
    file_path=$(find_file "$file" "${FILES[$file]}")
    if [ $? -eq 0 ]; then
        if [ -d "$file_path" ]; then
            # Count log files in directory based on type
            if [[ "$file" == "hbase_logs" ]]; then
                master_count=$(find "$file_path" -name "hbase-hbase-master-*.log*" -type f 2>/dev/null | wc -l)
                rs_count=$(find "$file_path" -name "hbase-hbase-regionserver-*.log*" -type f 2>/dev/null | wc -l)
                total_count=$((master_count + rs_count))
                print_success "Found: ${FILES[$file]} - $total_count files ($master_count master, $rs_count regionserver) in $file_path"
            else
                log_count=$(find "$file_path" -name "*.log*" -type f 2>/dev/null | wc -l)
                print_success "Found: ${FILES[$file]} - $log_count files in $file_path"
            fi
        else
            print_success "Found: $file (${FILES[$file]}) at $file_path"
        fi
        FOUND_FILES+=("$file")
        FILE_PATHS["$file"]="$file_path"
    else
        print_warning "Missing: $file (${FILES[$file]})"
        MISSING_FILES+=("$file")
    fi
done

if [ ${#FOUND_FILES[@]} -eq 0 ]; then
    print_error "No data files found in $DATA_DIR"
    print_info "Please upload files to the data directory first"
    print_info ""
    print_info "Expected file locations:"
    print_info "  EMR collection structure (new format):"
    print_info "    - $DATA_DIR/diagnostics/hbck_report.txt"
    print_info "    - $DATA_DIR/diagnostics/hbase_rootdir_paths.txt"
    print_info "    - $DATA_DIR/diagnostics/hbase_meta.txt"
    print_info "    - $DATA_DIR/logs/nodes/<instance-id>/applications/hbase/*.log*"
    print_info "  Or legacy format:"
    print_info "    - $DATA_DIR/logs/master/<instance-id>/applications/hbase/*.log*"
    print_info "    - $DATA_DIR/logs/regionserver/<instance-id>/applications/hbase/*.log*"
    print_info "  Or flat structure: $DATA_DIR/<filename>"
    exit 1
fi

echo ""
print_info "Found ${#FOUND_FILES[@]} file(s) to process"

# Display file structure information
if [ ${#FOUND_FILES[@]} -gt 0 ]; then
    print_info "File structure detected:"
    for file in "${FOUND_FILES[@]}"; do
        file_path="${FILE_PATHS[$file]}"
        if [[ "$file_path" == "$DATA_DIR/$file" ]]; then
            print_info "  - Flat structure: $file"
        else
            print_info "  - Hierarchical structure: $file -> $(basename $(dirname $file_path))/$(basename $file_path)"
        fi
    done
fi
# Step 4: Process HBase logs (Master and RegionServer)
if [[ " ${FOUND_FILES[*]} " =~ " hbase_logs " ]]; then
    print_header "Step 4: Processing HBase Logs"
    
    HBASE_LOG_PATH="${FILE_PATHS[hbase_logs]}"
    
    # Check if we have master logs
    master_count=$(find "$HBASE_LOG_PATH" -name "hbase-hbase-master-*.log*" -type f 2>/dev/null | wc -l)
    if [ $master_count -gt 0 ]; then
        print_info "Processing HBase Master logs ($master_count files) to hbase-master-logs-dev index..."
        
        # Create a temporary directory with only master logs
        TEMP_MASTER_DIR=$(mktemp -d)
        find "$HBASE_LOG_PATH" -name "hbase-hbase-master-*.log*" -type f -exec cp {} "$TEMP_MASTER_DIR/" \;
        
        python3 "$PROJECT_ROOT/scripts/core/inject_hbase_logs_to_opensearch.py" \
            "$TEMP_MASTER_DIR" \
            "hbase-master-logs-dev" \
            "$JOB_FLOW_ID" \
            "$OPENSEARCH_ENDPOINT" && {
            print_success "HBase Master logs processed successfully"
        } || {
            print_error "Failed to process HBase Master logs"
            rm -rf "$TEMP_MASTER_DIR"
            exit 1
        }
        
        # Cleanup temp directory
        rm -rf "$TEMP_MASTER_DIR"
    else
        print_warning "No HBase Master logs found"
    fi
    
    # Check if we have regionserver logs
    rs_count=$(find "$HBASE_LOG_PATH" -name "hbase-hbase-regionserver-*.log*" -type f 2>/dev/null | wc -l)
    if [ $rs_count -gt 0 ]; then
        print_info "Processing HBase RegionServer logs ($rs_count files) to hbase-regionserver-logs-dev index..."
        
        # Create a temporary directory with only regionserver logs
        TEMP_RS_DIR=$(mktemp -d)
        find "$HBASE_LOG_PATH" -name "hbase-hbase-regionserver-*.log*" -type f -exec cp {} "$TEMP_RS_DIR/" \;
        
        python3 "$PROJECT_ROOT/scripts/core/inject_hbase_logs_to_opensearch.py" \
            "$TEMP_RS_DIR" \
            "hbase-regionserver-logs-dev" \
            "$JOB_FLOW_ID" \
            "$OPENSEARCH_ENDPOINT" && {
            print_success "HBase RegionServer logs processed successfully"
        } || {
            print_error "Failed to process HBase RegionServer logs"
            rm -rf "$TEMP_RS_DIR"
            exit 1
        }
        
        # Cleanup temp directory
        rm -rf "$TEMP_RS_DIR"
    else
        print_warning "No HBase RegionServer logs found"
    fi
else
    print_warning "Skipping HBase logs (not found)"
fi

# Step 5: Process HBCK report
if [[ " ${FOUND_FILES[*]} " =~ " hbck_report.txt " ]]; then
    print_header "Step 5: Processing HBCK Report"
    
    run_with_batch_retry "$PROJECT_ROOT/scripts/core/inject_hbase_hbck_report_to_opensearch.py" \
        "${FILE_PATHS[hbck_report.txt]}" \
        "hbase-hbck-reports-dev" \
        "$JOB_FLOW_ID" \
        "$OPENSEARCH_ENDPOINT" && {
        print_success "HBCK report processed successfully"
    } || {
        print_error "Failed to process HBCK report"
        exit 1
    }
fi

# Step 6: Process HDFS path scan
if [[ " ${FOUND_FILES[*]} " =~ " hbase_rootdir_paths.txt " ]]; then
    print_header "Step 6: Processing HDFS Path Scan"
    
    run_with_batch_retry "$PROJECT_ROOT/scripts/core/inject_hbase_paths_to_opensearch.py" \
        "${FILE_PATHS[hbase_rootdir_paths.txt]}" \
        "hbase-rootdir-paths-dev" \
        "$JOB_FLOW_ID" \
        "$OPENSEARCH_ENDPOINT" && {
        print_success "HDFS path scan processed successfully"
    } || {
        print_error "Failed to process HDFS path scan"
        exit 1
    }
fi

# Step 7: Process HBase metadata
if [[ " ${FOUND_FILES[*]} " =~ " hbase_meta.txt " ]]; then
    print_header "Step 7: Processing HBase Metadata"
    
    # Convert to JSON first
    print_info "Converting metadata to JSON..."
    python3 "$PROJECT_ROOT/scripts/core/convert_meta_to_json.py" \
        "${FILE_PATHS[hbase_meta.txt]}" \
        "$DATA_DIR/hbase_meta.json" && {
        print_success "Metadata converted to JSON"
    } || {
        print_error "Failed to convert metadata to JSON"
        exit 1
    }
    
    # Inject to OpenSearch with automatic batch size retry
    print_info "Injecting metadata to OpenSearch..."
    run_with_batch_retry "$PROJECT_ROOT/scripts/core/inject_hbase_meta_to_opensearch.py" \
        "$DATA_DIR/hbase_meta.json" \
        "hbase-meta" \
        "$JOB_FLOW_ID" \
        "$OPENSEARCH_ENDPOINT" && {
        print_success "HBase metadata processed successfully"
    } || {
        print_error "Failed to process HBase metadata"
        exit 1
    }
fi

# Summary
print_header "Processing Complete!"

echo ""
print_success "Successfully processed ${#FOUND_FILES[@]} file(s)"
echo ""

if [ ${#MISSING_FILES[@]} -gt 0 ]; then
    print_warning "Skipped ${#MISSING_FILES[@]} missing file(s):"
    for file in "${MISSING_FILES[@]}"; do
        print_info "  - $file"
    done
    echo ""
fi

print_info "Next steps:"
print_info "  1. Access OpenSearch Dashboards: ${OPENSEARCH_ENDPOINT}/_dashboards"
print_info "  2. Start Kiro CLI for AI-powered analysis: kiro-cli"
print_info "  3. Query your data using the job flow ID: $JOB_FLOW_ID"
echo ""
print_info "For troubleshooting guides, see:"
print_info "  - HBase Inconsistency Analysis: docs/validation/TEST-KIRO-CLI-INCONSISTENCY.md"
print_info "  - HBase Log Analysis: docs/validation/TEST-KIRO-CLI-LOGS.md"
echo ""
