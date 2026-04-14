#!/bin/bash
# EMR HBase Diagnostics Collection Script
# This script runs as an EMR step to collect HBase diagnostics and upload to S3
# Usage: ./emr_hbase_diagnostics.sh <s3_output_bucket> <job_flow_id> [lookback_hours]

set -e

# Error handling function
error_exit() {
    echo "✗ Error: $1" >&2
    exit "${2:-1}"
}

# Warning function
warn() {
    echo "⚠ Warning: $1" >&2
}

# Success function
success() {
    echo "✓ $1"
}

# Parse arguments
S3_BUCKET="$1"
JOB_FLOW_ID="$2"
LOOKBACK_HOURS="${3:-4}"  # Default to 4 hours if not specified

if [ -z "$S3_BUCKET" ] || [ -z "$JOB_FLOW_ID" ]; then
    error_exit "Usage: $0 <s3_bucket> <job_flow_id> [lookback_hours]"
fi

# Validate S3 bucket format
if [[ ! "$S3_BUCKET" =~ ^[a-z0-9][a-z0-9.-]*[a-z0-9]$ ]]; then
    error_exit "Invalid S3 bucket name: $S3_BUCKET"
fi

# Validate job flow ID format
if [[ ! "$JOB_FLOW_ID" =~ ^j-[A-Z0-9]+$ ]]; then
    error_exit "Invalid EMR job flow ID: $JOB_FLOW_ID (expected format: j-XXXXX)"
fi

# Validate lookback hours is a positive integer
if ! [[ "$LOOKBACK_HOURS" =~ ^[0-9]+$ ]] || [ "$LOOKBACK_HOURS" -lt 1 ]; then
    error_exit "Invalid lookback hours: $LOOKBACK_HOURS (must be a positive integer)"
fi

# Create temporary directory
TEMP_DIR="/tmp/hbase-diagnostics-${JOB_FLOW_ID}"
if ! mkdir -p "$TEMP_DIR"; then
    error_exit "Failed to create temporary directory: $TEMP_DIR"
fi

echo "Starting HBase diagnostics collection..."
echo "Output bucket: s3://${S3_BUCKET}"
echo "Job Flow ID: ${JOB_FLOW_ID}"
echo "Lookback hours: ${LOOKBACK_HOURS}"
echo "Temp directory: ${TEMP_DIR}"

# Set up HBase environment
export HBASE_CONF_DIR="${HBASE_CONF_DIR:-/etc/hbase/conf}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-8-amazon-corretto}"

# Verify HBase configuration directory exists
if [ ! -d "$HBASE_CONF_DIR" ]; then
    warn "HBase configuration directory not found: $HBASE_CONF_DIR"
    warn "Some operations may fail"
fi

# Verify AWS CLI is available
if ! command -v aws &> /dev/null; then
    error_exit "AWS CLI not found. Please install AWS CLI to use this script."
fi

# Verify S3 bucket is accessible
if ! aws s3 ls "s3://${S3_BUCKET}" &> /dev/null; then
    error_exit "Cannot access S3 bucket: s3://${S3_BUCKET}. Check permissions and bucket existence."
fi

# Function to upload file to S3
upload_to_s3() {
    local file="$1"
    local s3_key="$2"
    
    if [ ! -f "$file" ]; then
        warn "File does not exist: $file"
        return 1
    fi
    
    if [ ! -s "$file" ]; then
        warn "File is empty: $file"
        # Still upload empty files for completeness
    fi
    
    echo "Uploading $file to s3://${S3_BUCKET}/${s3_key}"
    
    if aws s3 cp "$file" "s3://${S3_BUCKET}/${s3_key}" --sse AES256 2>&1; then
        success "Upload complete: $file"
        return 0
    else
        warn "Failed to upload $file to S3"
        return 1
    fi
}

# 1. Collect HBase HBCK Report
echo ""
echo "=== Running HBase HBCK Report ==="
HBCK_FILE="${TEMP_DIR}/hbck_report.txt"

# Check if hbase command is available
if ! command -v hbase &> /dev/null; then
    warn "HBase command not found in PATH"
    echo "HBase command not found" > "$HBCK_FILE"
    echo "Error: hbase command is not available" >> "$HBCK_FILE"
    upload_to_s3 "$HBCK_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbck_report.txt"
else
    # Run HBCK and capture output regardless of exit code
    # Exit code 255 means inconsistencies were found, which is expected and not an error
    # Temporarily disable exit-on-error for this command
    set +e
    if sudo -u hbase hbase hbck -details > "$HBCK_FILE" 2>&1; then
        HBCK_EXIT_CODE=0
    elif [ -n "$SUDO_USER" ]; then
        # Try without sudo if we're already running as hbase user
        hbase hbck -details > "$HBCK_FILE" 2>&1
        HBCK_EXIT_CODE=$?
    else
        HBCK_EXIT_CODE=$?
    fi
    set -e

    if [ $HBCK_EXIT_CODE -eq 0 ]; then
        success "HBCK report generated successfully (Status: CONSISTENT)"
    elif [ $HBCK_EXIT_CODE -eq 255 ]; then
        success "HBCK report generated successfully (Status: INCONSISTENT - this is informational)"
    else
        warn "HBCK command completed with exit code: $HBCK_EXIT_CODE"
    fi

    # Check if output file has content
    if [ ! -s "$HBCK_FILE" ]; then
        warn "HBCK report generation produced no output"
        echo "HBCK report generation failed - no output" > "$HBCK_FILE"
        echo "Error: Could not run hbase hbck command" >> "$HBCK_FILE"
    fi

    upload_to_s3 "$HBCK_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbck_report.txt"
fi

# 2. Collect HBase Meta Table Scan
echo ""
echo "=== Running HBase Meta Table Scan ==="
META_FILE="${TEMP_DIR}/hbase_meta.txt"

# Check if hbase command is available
if ! command -v hbase &> /dev/null; then
    warn "HBase command not found in PATH"
    echo "HBase command not found" > "$META_FILE"
    echo "Error: hbase command is not available" >> "$META_FILE"
    upload_to_s3 "$META_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbase_meta.txt"
else
    # Create HBase shell command
    cat > "${TEMP_DIR}/scan_meta.hbase" << 'EOF'
scan "hbase:meta"
exit
EOF

    # Run HBase shell with the scan command
    set +e
    if sudo -u hbase hbase shell "${TEMP_DIR}/scan_meta.hbase" > "$META_FILE" 2>&1; then
        success "Meta table scan completed successfully"
    elif hbase shell "${TEMP_DIR}/scan_meta.hbase" > "$META_FILE" 2>&1; then
        success "Meta table scan completed successfully (without sudo)"
    else
        warn "Meta table scan failed"
        echo "Meta table scan failed" > "$META_FILE"
        echo "Error: Could not run hbase shell command" >> "$META_FILE"
    fi
    set -e
    
    upload_to_s3 "$META_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbase_meta.txt"
fi

# 3. Collect HBase Root Directory Path Scan
echo ""
echo "=== Running HBase Root Directory Path Scan ==="
PATHS_FILE="${TEMP_DIR}/hbase_rootdir_paths.txt"

# Detect HBase root directory from configuration
if [ ! -f "/etc/hbase/conf/hbase-site.xml" ]; then
    warn "HBase configuration file not found: /etc/hbase/conf/hbase-site.xml"
    echo "HBase configuration file not found" > "$PATHS_FILE"
    echo "Error: /etc/hbase/conf/hbase-site.xml does not exist" >> "$PATHS_FILE"
    upload_to_s3 "$PATHS_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbase_rootdir_paths.txt"
else
    HBASE_ROOTDIR=$(grep -A 1 "hbase.rootdir" /etc/hbase/conf/hbase-site.xml | grep "<value>" | sed 's/.*<value>\(.*\)<\/value>.*/\1/' || echo "")

    if [ -z "$HBASE_ROOTDIR" ]; then
        warn "Could not detect HBase root directory from configuration"
        echo "Could not detect HBase root directory" > "$PATHS_FILE"
        echo "Check /etc/hbase/conf/hbase-site.xml for hbase.rootdir property" >> "$PATHS_FILE"
    else
        echo "HBase root directory: $HBASE_ROOTDIR"
        
        # Check if S3 or HDFS
        if [[ "$HBASE_ROOTDIR" == s3://* ]] || [[ "$HBASE_ROOTDIR" == s3n://* ]]; then
            # S3 storage - convert s3n:// to s3:// if needed
            HBASE_ROOTDIR="${HBASE_ROOTDIR/s3n:\/\//s3:\/\/}"
            echo "Scanning S3 path: $HBASE_ROOTDIR"
            
            if aws s3 ls "$HBASE_ROOTDIR" --recursive > "$PATHS_FILE" 2>&1; then
                success "S3 path scan completed"
            else
                warn "S3 listing failed"
                echo "S3 listing failed" > "$PATHS_FILE"
            fi
        else
            # HDFS storage
            echo "Scanning HDFS path: $HBASE_ROOTDIR"
            
            if command -v hdfs &> /dev/null; then
                if hdfs dfs -ls -R "$HBASE_ROOTDIR" > "$PATHS_FILE" 2>&1; then
                    success "HDFS path scan completed"
                else
                    warn "HDFS listing failed"
                    echo "HDFS listing failed" > "$PATHS_FILE"
                fi
            else
                warn "HDFS command not found"
                echo "HDFS command not found" > "$PATHS_FILE"
            fi
        fi
    fi
    
    upload_to_s3 "$PATHS_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbase_rootdir_paths.txt"
fi

# 4. Collect HBase process information
echo ""
echo "=== Collecting HBase Process Information ==="
PROCESS_FILE="${TEMP_DIR}/hbase_processes.txt"

echo "HBase Process Information" > "$PROCESS_FILE"
echo "=========================" >> "$PROCESS_FILE"
echo "" >> "$PROCESS_FILE"

if command -v pgrep &> /dev/null; then
    if pgrep -f "HMaster|HRegionServer" >> "$PROCESS_FILE" 2>&1; then
        success "Found HBase processes"
    else
        warn "No HBase processes found"
        echo "No HBase processes found" >> "$PROCESS_FILE"
    fi
else
    warn "pgrep command not found"
    echo "pgrep command not found" >> "$PROCESS_FILE"
fi

upload_to_s3 "$PROCESS_FILE" "emr-logs/${JOB_FLOW_ID}/diagnostics/hbase_processes.txt"

# 5. Collect HBase logs from EMR log location
echo "=== Collecting HBase Logs from S3 ==="
echo "Lookback hours: ${LOOKBACK_HOURS}"

# Get the EMR log URI from instance metadata or configuration
EMR_LOG_URI=""

# Try to get log URI from EMR cluster metadata
if command -v aws &> /dev/null; then
    # Get instance ID
    INSTANCE_ID=$(ec2-metadata --instance-id 2>/dev/null | cut -d " " -f 2)
    
    if [ -n "$INSTANCE_ID" ]; then
        # Try to get cluster ID from instance tags
        CLUSTER_ID=$(aws ec2 describe-tags --filters "Name=resource-id,Values=${INSTANCE_ID}" "Name=key,Values=aws:elasticmapreduce:job-flow-id" --query 'Tags[0].Value' --output text 2>/dev/null)
        
        if [ -n "$CLUSTER_ID" ] && [ "$CLUSTER_ID" != "None" ]; then
            # Get log URI from cluster description
            EMR_LOG_URI=$(aws emr describe-cluster --cluster-id "$CLUSTER_ID" --query 'Cluster.LogUri' --output text 2>/dev/null)
        fi
    fi
fi

# If we found the log URI, collect HBase logs
if [ -n "$EMR_LOG_URI" ] && [ "$EMR_LOG_URI" != "None" ]; then
    echo "Found EMR log URI: $EMR_LOG_URI"
    
    # Convert s3n:// to s3:// if needed
    EMR_LOG_URI="${EMR_LOG_URI/s3n:\/\//s3:\/\/}"
    
    # Remove trailing slash
    EMR_LOG_URI="${EMR_LOG_URI%/}"
    
    # Construct the path to HBase logs
    HBASE_LOG_PATH="${EMR_LOG_URI}/${JOB_FLOW_ID}/node/"
    
    echo "Searching for HBase logs in: $HBASE_LOG_PATH"
    
    # Build include patterns array for the lookback period
    INCLUDE_ARGS=(
        --recursive
        --exclude "*"
        --include "*/applications/hbase/hbase-hbase-master-*.log.gz"
        --include "*/applications/hbase/hbase-hbase-master-*.log"
        --include "*/applications/hbase/hbase-hbase-regionserver-*.log.gz"
        --include "*/applications/hbase/hbase-hbase-regionserver-*.log"
    )
    
    # Add timestamped log patterns for each hour in the lookback period
    for ((i=1; i<=$LOOKBACK_HOURS; i++)); do
        # Calculate the timestamp for i hours ago
        if command -v date &> /dev/null; then
            # Linux date command
            TIMESTAMP=$(date -u -d "$i hours ago" +"%Y-%m-%d-%H" 2>/dev/null || date -u -v-${i}H +"%Y-%m-%d-%H" 2>/dev/null)
            if [ -n "$TIMESTAMP" ]; then
                INCLUDE_ARGS+=(--include "*/applications/hbase/*-${TIMESTAMP}.gz")
            fi
        fi
    done
    
    # Copy all HBase logs to unified nodes directory (preserves instance-id structure)
    echo "Copying HBase logs (last ${LOOKBACK_HOURS} hours) to unified nodes directory..."
    aws s3 cp "$HBASE_LOG_PATH" "s3://${S3_BUCKET}/emr-logs/${JOB_FLOW_ID}/logs/nodes/" \
        --sse AES256 \
        "${INCLUDE_ARGS[@]}" \
        2>&1 | tee -a "${TEMP_DIR}/log_copy.log" || echo "No HBase logs found or copy failed"
    
    # Upload the log copy summary
    if [ -f "${TEMP_DIR}/log_copy.log" ]; then
        upload_to_s3 "${TEMP_DIR}/log_copy.log" "emr-logs/${JOB_FLOW_ID}/diagnostics/log_copy_summary.txt"
    fi
    
    echo "HBase log collection complete (${LOOKBACK_HOURS} hours)"
else
    echo "Could not determine EMR log URI, skipping HBase log collection"
    echo "You can manually collect logs using the Python wizard"
fi

# 6. Create manifest file
echo "=== Creating Manifest ==="
MANIFEST_FILE="${TEMP_DIR}/manifest.json"

cat > "$MANIFEST_FILE" << EOF
{
  "job_flow_id": "${JOB_FLOW_ID}",
  "collection_date": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "collection_method": "emr_step",
  "s3_bucket": "${S3_BUCKET}",
  "s3_prefix": "emr-logs/${JOB_FLOW_ID}",
  "lookback_hours": ${LOOKBACK_HOURS},
  "files": [
    "diagnostics/hbck_report.txt",
    "diagnostics/hbase_meta.txt",
    "diagnostics/hbase_rootdir_paths.txt",
    "diagnostics/hbase_processes.txt",
    "diagnostics/log_copy_summary.txt",
    "logs/nodes/"
  ]
}
EOF

upload_to_s3 "$MANIFEST_FILE" "emr-logs/${JOB_FLOW_ID}/manifest.json"

# Cleanup
echo "=== Cleaning up temporary files ==="
rm -rf "$TEMP_DIR"

echo "=== HBase diagnostics collection complete ==="
echo "All files uploaded to s3://${S3_BUCKET}/emr-logs/${JOB_FLOW_ID}/"
