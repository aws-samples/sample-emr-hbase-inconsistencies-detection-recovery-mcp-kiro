# HBase Log Analysis with OpenSearch and Kiro

A streamlined solution for analyzing HBase logs, HBCK reports, HDFS path scans, and metadata using OpenSearch vector search and Kiro CLI integration.

## Table of Contents

- [Features](#features)
- [Quick Start Workflow](#quick-start-workflow)
  - [Step 1: Deploy CloudFormation Template](#step-1-deploy-cloudformation-template)
  - [Step 2: Connect to EC2 Instance](#step-2-connect-to-ec2-instance)
  - [Step 3: Run Automated Setup](#step-3-run-automated-setup)
  - [Step 4: Collect Logs from EMR Cluster](#step-4-collect-logs-from-emr-cluster)
  - [Step 5: Process Your Data](#step-5-process-your-data)
  - [Step 6: Analyze with Kiro CLI](#step-6-analyze-with-kiro-cli)
- [What Gets Collected](#what-gets-collected)
- [Analysis Capabilities](#analysis-capabilities)
- [Project Structure](#project-structure)
- [License](#license)

## Features

- 🔍 **Vector Search**: Semantic search across HBase logs using OpenSearch
- 📊 **HBCK Analysis**: Parse and analyze HBase consistency check reports
- 📁 **Path Scan Processing**: Analyze HDFS/S3 directory structures
- 🗂️ **Metadata Indexing**: Index and search HBase metadata from hbase:meta table
- 🤖 **AI-Powered Analysis**: Kiro CLI integration with HBase source code knowledge
- 🔒 **Security-First**: Uses AWS Systems Manager (no SSH keys required)
- 📦 **Simple Deployment**: CloudFormation template deployment

## Quick Start Workflow

### Step 1: Deploy CloudFormation Template

**Instance Sizing Recommendations:**
- **Default**: m7g.xlarge (4 vCPU, 16 GB RAM) - Graviton3, best price-performance
- **Large workloads**: m7g.2xlarge (8 vCPU, 32 GB RAM) - faster indexing
- **Very large clusters**: m7g.4xlarge (16 vCPU, 64 GB RAM) - maximum performance

**Why Graviton?** AWS Graviton processors deliver up to 40% better price-performance compared to x86-based instances, making them ideal for CPU-intensive tasks like Kiro knowledge base indexing.

**Note**: Kiro CLI indexes HBase source repositories (~500MB of code) which requires significant CPU and memory. The default m7g.xlarge provides excellent performance for most use cases.

```bash
# From your local machine
aws cloudformation create-stack \
  --stack-name dev-hbase-log-analysis \
  --template-body file://cloudformation/hbase-log-analysis-simple.yaml \
  --parameters \
    ParameterKey=EnvironmentName,ParameterValue=dev \
    ParameterKey=EC2InstanceType,ParameterValue=m7g.xlarge \
    ParameterKey=SecurityAlertEmail,ParameterValue=your-email@example.com \
  --capabilities CAPABILITY_IAM \
  --region us-east-1

# Wait for deployment to complete (~15-20 minutes)
aws cloudformation wait stack-create-complete \
  --stack-name dev-hbase-log-analysis \
  --region us-east-1
```

### Step 2: Connect to EC2 Instance

```bash
# Get instance ID
INSTANCE_ID=$(aws cloudformation describe-stacks \
  --stack-name dev-hbase-log-analysis \
  --query 'Stacks[0].Outputs[?OutputKey==`EC2InstanceId`].OutputValue' \
  --output text \
  --region us-east-1)

# Connect via SSM
aws ssm start-session --target $INSTANCE_ID --region us-east-1
```

### Step 3: Run Automated Setup

```bash
# On EC2 instance
sudo su - ec2-user

# Re-install aws cli
sudo dnf remove awscli -y

# For ARM64 (Graviton instances - default)
curl "https://awscli.amazonaws.com/awscli-exe-linux-aarch64.zip" -o "awscliv2.zip"

# For x86_64 (if using non-Graviton instances)
# curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip"

unzip awscliv2.zip
sudo ./aws/install

# update $PATH in ~/.bashrc
echo 'export PATH=$PATH:/usr/local/bin/' >> ~/.bashrc

# Reload ~/.bashrc
source ~/.bashrc

# Fork and clone the source code repository on GitHub: sample-emr-hbase-inconsistencies-detection-recovery-mcp-kiro
git clone https://github.com/YOUR_USERNAME/sample-emr-hbase-inconsistencies-detection-recovery-mcp-kiro.git hbase-analysis
cd hbase-analysis

# Run automated setup
chmod +x ./scripts/setup/automated-system-setup.sh
./scripts/setup/automated-system-setup.sh \
  --emr-version emr-7.12.0 \
  --stack-name dev-hbase-log-analysis \
  --region us-east-1
```

**What this installs:**
- uv package manager
- Kiro CLI
- HBase source repositories (Apache HBase + HBase Operator Tools)
- OpenSearch MCP Server
- Python dependencies

### Step 4: Collect Logs from EMR Cluster

```bash
# On EMR primary node
sudo su - hadoop

# Fork and clone the source code repository on GitHub: sample-emr-hbase-inconsistencies-detection-recovery-mcp-kiro
git clone https://github.com/YOUR_USERNAME/sample-emr-hbase-inconsistencies-detection-recovery-mcp-kiro.git hbase-analysis
cd hbase-analysis

# Run collection wizard
python3 scripts/utilities/emr_log_collection/emr_cluster_wizard_v2.py
```

**What this collects:**
- HBase Master logs (last 4 hours)
- HBase RegionServer logs from CORE nodes (last 4 hours)
- HBCK reports (with 4-hour timeout for large clusters)
- HBase metadata (hbase:meta table scans)
- Path scans (HDFS/S3 directory structures)

**Time**: 30-60 minutes for large clusters

### Step 5: Process Your Data

```bash
# On analytics EC2 instance
sudo su - ec2-user

# Download logs from S3
mkdir -p /tmp/hbase-log-analysis
cd /tmp/hbase-log-analysis
aws s3 sync s3://<S3-BUCKET-NAME>/emr-logs/<EMR-JOBFLOW-ID>/ .

# Run automated processing
cd ~/hbase-analysis
chmod +x ./scripts/processing/automated-log-processing.sh
./scripts/processing/automated-log-processing.sh \
  --job-flow-id j-YOUR-JOB-FLOW-ID \
  --stack-name dev-hbase-log-analysis
```

**What this processes:**
- HBase logs → OpenSearch indices (hbase-master-logs-dev, hbase-regionserver-logs-dev)
- HBCK reports → OpenSearch index (hbase-hbck-dev)
- Path scans → OpenSearch index (hbase-rootdir-paths-dev)
- Metadata → OpenSearch index (hbase-meta-dev)

### Step 6: Analyze with Kiro CLI

```bash
# Start Kiro CLI
kiro-cli
```

If you cannot see "Apache HBase source code" and "HBase operational tools" 2 knowledge bases, you can manually add them through the following commands: 
```
# Note: Large repositories (~500MB) may take a while to index. Check progress with: /knowledge show
/knowledge add --name "HBase operational tools" --path /opt/hbase-repositories/hbase-operator-tools"
/knowledge add --name "Apache HBase source code" --path /opt/hbase-repositories/hbase"
```

For HBase inconsistency analysis, you can provide the following guidelines to Kiro:

```
# HBase Inconsistency Detection and Remediation Guidelines

## Search Strategy
- Use fuzzy search for case variations/typos, term query for exact region IDs, match_phrase for paths, query_string for logs
- Always use .keyword subfields for exact text matching
- Cross-reference filesystem (wildcard: {"wildcard": {"path": "*<region_id>*"}}) with hbase:meta (match: {"match": {"row_key": "<region_id>"}})
- The total region count in hbase meta must match the total matched document count of wildcard path like "*/.regioninfo" in hbase rootdir path.  
- All terms of region_name.keyword for a region encoded name must match a wildcard path like "*/.regioninfo"
- All terms of table_name.keyword for a table must match a wildcard path like "*/.tabledesc*"
- 1595e783b53d99cd5eef43b6debb2682 is the master store region that will locate in <hbase-root-dir>/MasterData/data/master/store/1595e783b53d99cd5eef43b6debb2682/
- May cross check with the raw logs in /tmp/hbase-log-analysis/

## Issue Types
Orphan regions, missing .regioninfo, missing/extra regions in hbase:meta, rowkey holes, stuck RIT, master initialization failures

## Analysis Steps

### 1. Cross-Reference Meta vs Filesystem
- Filesystem regions NOT in hbase:meta → ORPHAN REGION
- Meta regions NOT in filesystem → MISSING REGION

### 2. Validate Region Chain Continuity
- Sort regions by STARTKEY, verify region[i].ENDKEY == region[i+1].STARTKEY
- First STARTKEY must be '', last ENDKEY must be ''
- Gaps → ROWKEY HOLE

### 3. Check Region States
- state != 'OPEN' → Check RIT
- Missing server assignment → UNASSIGNED
- Multiple servers → SPLIT BRAIN
- "deployed_servers" field must have only one region server address like "ip-xxx-xxx-xxx-xxx.ec2.internal,16020,1770781485397" . The value should not be null or have multiple values. 

### 4. Validate .regioninfo Files
- Missing .regioninfo in region directory → CORRUPT REGION

### 5. Cross-Check HBCK Report
- Compare orphan counts, RIT regions, filesystem vs meta region counts

### 6. Analyze Logs
- Search: "updating hbase:meta row=<region>", "STUCK", "RIT", "Failed" + "<region>", "Split"/"Merge" + "<region>"

## Remediation
- Reference knowledge bases: "Apache HBase source code", "HBase operational tools"
- Use hbck2: /usr/lib/hbase-operator-tools/hbase-hbck2.jar
- Prefix commands with sudo -u hbase
- Use aws s3 for S3-based rootdir
- Wait 300s after creating holes before hbck fixMeta (catalog janitor cycle)
- Use unassign instead of deprecated close_region
- If the region does not have .regioninfo in  <hbase-root-dir>/data/<namespace>/<table-name>/<region-encoded-name>/ but hbase:meta has that region's information and that region has been deployed on a healthy region server, you can use hbase shell to unassign and assign the region to re-generate .regioninfo
- Always add "sudo -u hbase hbase" before "hbase shell" and "hbase hbck" commands

## Job flow
Target: <your-job-flow-id>
Inconsistency to detect: All kinds of inconsistencies


```

## What Gets Collected

The EMR collection wizard gathers:

1. **HBase Logs** (last 4 hours)
   - Master logs: `hbase-hbase-master-*.log*`
   - RegionServer logs: `hbase-hbase-regionserver-*.log*`
   - Stored in: `logs/nodes/<instance-id>/applications/hbase/`

2. **Diagnostics**
   - HBCK report: `hbck_report.txt`
   - HBase metadata: `hbase_meta.txt`
   - Path scan: `hbase_rootdir_paths.txt`
   - Stored in: `diagnostics/`

3. **Manifest**
   - Collection metadata: `manifest.json`
   - Includes timestamps, lookback hours, S3 paths

## Analysis Capabilities

**With Kiro CLI, you can:**

- **Find inconsistencies**: Region holes, orphaned regions, missing HFiles
- **Analyze errors**: ERROR and WARN logs with context from HBase source code
- **Correlate issues**: Link log errors with HBCK findings and filesystem state
- **Get recommendations**: AI-powered suggestions based on HBase source code
- **Query naturally**: Ask questions in plain English about your HBase cluster

**Knowledge bases available:**
- Apache HBase source code
- HBase Operator Tools
- Your indexed logs, HBCK reports, metadata, and path scans

## Project Structure

```
hbase-log-analysis-opensearch/
├── cloudformation/
│   └── hbase-log-analysis-simple.yaml    # CloudFormation template
│
├── scripts/
│   ├── setup/
│   │   └── automated-system-setup.sh     # System setup script
│   │
│   ├── utilities/emr_log_collection/
│   │   └── emr_cluster_wizard_v2.py      # EMR log collection wizard
│   │
│   ├── processing/
│   │   └── automated-log-processing.sh   # Log processing script
│   │
│   └── core/
│       ├── inject_hbase_logs_to_opensearch.py
│       ├── inject_hbase_hbck_report_to_opensearch.py
│       ├── inject_hbase_meta_to_opensearch.py
│       ├── inject_hbase_paths_to_opensearch.py
│       └── convert_meta_to_json.py
│
└── docs/
    └── validation/
        ├── KIRO-CLI-INCONSISTENCY.md     # Inconsistency analysis guide
        └── KIRO-CLI-LOGS.md              # Log analysis guide
```

## License

This project is licensed under the MIT-0 License. See the LICENSE file for details.
