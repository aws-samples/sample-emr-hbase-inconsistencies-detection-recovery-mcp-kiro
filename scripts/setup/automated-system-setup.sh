#!/bin/bash
#
# Automated System Setup Script for HBase Log Analysis
# This script automates the installation and configuration of:
# - uv package manager
# - Kiro CLI
# - HBase source repositories
# - MCP server configuration
# - Python dependencies
#
# Usage:
#   ./automated-system-setup.sh [OPTIONS]
#
# Options:
#   --emr-version <version>    EMR version for HBase repository cloning (e.g., emr-6.15.0 or 7.12.0)
#   --stack-name <name>        CloudFormation stack name (default: dev-hbase-log-analysis)
#   --region <region>          AWS region (default: us-east-1)
#   --skip-kiro-login          Skip Kiro CLI login step (requires manual login later)
#   --help                     Show this help message
#

set -e  # Exit on error

# Trap errors and provide helpful messages
trap 'handle_error $? $LINENO' ERR

handle_error() {
    local exit_code=$1
    local line_number=$2
    print_error "Script failed at line $line_number with exit code $exit_code"
    print_info "Check the error message above for details"
    print_info "You can continue setup manually using the System Setup guide"
    exit $exit_code
}

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Default values
STACK_NAME="dev-hbase-log-analysis"
AWS_REGION="us-east-1"
EMR_VERSION=""
SKIP_KIRO_LOGIN=false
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

# Function to show usage
show_usage() {
    cat << EOF
Automated System Setup Script for HBase Log Analysis

Usage:
  $0 [OPTIONS]

Options:
  --emr-version <version>    EMR version for HBase repository cloning (e.g., emr-6.15.0 or 7.12.0)
  --stack-name <name>        CloudFormation stack name (default: dev-hbase-log-analysis)
  --region <region>          AWS region (default: us-east-1)
  --skip-kiro-login          Skip Kiro CLI login step (requires manual login later)
  --help                     Show this help message

Examples:
  # Full automated setup with EMR 6.15.0
  $0 --emr-version emr-6.15.0

  # Setup with custom stack name and region
  $0 --emr-version 7.12.0 --stack-name MyStack --region us-west-2

  # Setup without Kiro login (login manually later)
  $0 --emr-version emr-6.15.0 --skip-kiro-login

EOF
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --emr-version)
            EMR_VERSION="$2"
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
        --skip-kiro-login)
            SKIP_KIRO_LOGIN=true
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

# Validate EMR version is provided
if [ -z "$EMR_VERSION" ]; then
    print_error "EMR version is required. Use --emr-version option."
    echo ""
    show_usage
    exit 1
fi

print_header "HBase Log Analysis - Automated System Setup"

print_info "Configuration:"
print_info "  EMR Version: $EMR_VERSION"
print_info "  Stack Name: $STACK_NAME"
print_info "  AWS Region: $AWS_REGION"
print_info "  Skip Kiro Login: $SKIP_KIRO_LOGIN"
echo ""

# Step 1: Install uv package manager
print_header "Step 1: Installing uv Package Manager"

if command -v uv &> /dev/null; then
    print_success "uv is already installed ($(uv --version))"
else
    print_info "Installing uv..."
    curl -LsSf https://astral.sh/uv/install.sh | sh
    
    # Add to PATH
    export PATH="$HOME/.cargo/bin:$PATH"
    
    if command -v uv &> /dev/null; then
        print_success "uv installed successfully ($(uv --version))"
        
        # Add to bashrc if not already there
        if ! grep -q 'export PATH="$HOME/.cargo/bin:$PATH"' ~/.bashrc; then
            echo 'export PATH="$HOME/.cargo/bin:$PATH"' >> ~/.bashrc
            print_success "Added uv to ~/.bashrc"
        fi
    else
        print_error "Failed to install uv"
        exit 1
    fi
fi

# Test OpenSearch MCP Server
print_info "Testing OpenSearch MCP Server..."
if uvx opensearch-mcp-server-py --help &> /dev/null; then
    print_success "OpenSearch MCP Server is accessible via uvx"
else
    print_warning "OpenSearch MCP Server test failed (will be available when needed)"
fi

# Step 2: Install Kiro CLI
print_header "Step 2: Installing Kiro CLI"

if command -v kiro-cli &> /dev/null; then
    print_success "Kiro CLI is already installed ($(kiro-cli --version 2>&1 | head -1))"
else
    print_info "Downloading Kiro CLI installer..."
    
    # Detect architecture
    ARCH=$(uname -m)
    if [ "$ARCH" = "aarch64" ] || [ "$ARCH" = "arm64" ]; then
        KIRO_URL="https://desktop-release.q.us-east-1.amazonaws.com/latest/kirocli-aarch64-linux.zip"
    else
        KIRO_URL="https://desktop-release.q.us-east-1.amazonaws.com/latest/kirocli-x86_64-linux.zip"
    fi
    
    curl --proto '=https' --tlsv1.2 -sSf "$KIRO_URL" -o kirocli.zip
    
    print_info "Extracting installer..."
    unzip -q kirocli.zip
    
    print_info "Running installer..."
    # Disable exit on error and trap temporarily for installer
    set +e
    trap - ERR
    ./kirocli/install.sh
    INSTALL_EXIT_CODE=$?
    trap 'handle_error $? $LINENO' ERR
    set -e
    
    # Add to PATH
    export PATH="$HOME/.local/bin:$PATH"
    
    # Clean up
    rm -rf kirocli kirocli.zip
    
    if command -v kiro-cli &> /dev/null; then
        print_success "Kiro CLI installed successfully"
        
        # Add to bashrc if not already there
        if ! grep -q 'export PATH="$HOME/.local/bin:$PATH"' ~/.bashrc; then
            echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc
            print_success "Added Kiro CLI to ~/.bashrc"
        fi
    else
        if [ $INSTALL_EXIT_CODE -ne 0 ]; then
            print_warning "Kiro CLI installer exited with code $INSTALL_EXIT_CODE"
            print_info "This may be due to browser authentication during installation"
            print_info "Checking if Kiro CLI was installed despite the error..."
        fi
        
        # Check again after a moment
        sleep 2
        if command -v kiro-cli &> /dev/null; then
            print_success "Kiro CLI was installed successfully (despite installer error)"
        else
            print_error "Failed to install Kiro CLI"
            print_info "You can install it manually by following the System Setup guide"
            print_info "Continuing with remaining setup steps..."
            # Don't exit - continue with setup
        fi
    fi
fi

# Kiro CLI login
if [ "$SKIP_KIRO_LOGIN" = false ]; then
    # Check if Kiro CLI is available
    if ! command -v kiro-cli &> /dev/null; then
        print_warning "Kiro CLI is not installed - skipping login"
        print_info "Install Kiro CLI manually and then run: kiro-cli login --use-device-flow"
    else
        print_info "Initiating Kiro CLI login..."
        print_warning "You will need to authenticate using device flow"
        print_warning "Follow the instructions to complete authentication"
        echo ""
        
        # Check if we're in a headless environment (no DISPLAY variable)
        if [ -z "$DISPLAY" ]; then
            print_info "Headless environment detected - using device flow authentication"
            USE_DEVICE_FLOW="--use-device-flow"
        else
            print_info "GUI environment detected - attempting browser authentication"
            USE_DEVICE_FLOW=""
        fi
        
        # Temporarily disable exit on error and trap for login attempt
        set +e
        trap - ERR
        kiro-cli login $USE_DEVICE_FLOW
        LOGIN_EXIT_CODE=$?
        trap 'handle_error $? $LINENO' ERR
        set -e
        
        if [ $LOGIN_EXIT_CODE -ne 0 ]; then
            print_warning "Kiro CLI login failed or was skipped (exit code: $LOGIN_EXIT_CODE)"
            print_info "This is not critical - you can login later by running:"
            print_info "  kiro-cli login --use-device-flow"
            print_info ""
            print_info "Common reasons for login failure:"
            print_info "  - No browser available (use device flow authentication)"
            print_info "  - Network connectivity issues"
            print_info "  - Authentication timeout"
            print_info ""
            print_info "Continuing with setup..."
        else
            print_success "Kiro CLI login completed successfully"
        fi
    fi
else
    print_warning "Skipping Kiro CLI login (--skip-kiro-login flag provided)"
    print_info "Login later by running: kiro-cli login --use-device-flow"
fi

# Step 3: Install system dependencies
print_header "Step 3: Installing System Dependencies"

# Check and install git
if command -v git &> /dev/null; then
    print_success "git is already installed ($(git --version))"
else
    print_info "Installing git..."
    sudo dnf install -y git
    
    if command -v git &> /dev/null; then
        print_success "git installed successfully ($(git --version))"
    else
        print_error "Failed to install git"
        exit 1
    fi
fi

# Check and install unzip (needed for Kiro CLI)
if command -v unzip &> /dev/null; then
    print_success "unzip is already installed"
else
    print_info "Installing unzip..."
    sudo dnf install -y unzip
    print_success "unzip installed successfully"
fi

# Step 4: Set up working directory
print_header "Step 4: Setting Up Working Directory"

# Try to find the project root
if [ -d "$PROJECT_ROOT" ] && [ -d "$PROJECT_ROOT/scripts" ]; then
    print_success "Project repository found at: $PROJECT_ROOT"
    cd "$PROJECT_ROOT"
elif [ -d "/home/ec2-user/hbase-analysis" ]; then
    PROJECT_ROOT="/home/ec2-user/hbase-analysis"
    print_success "Project repository found at: $PROJECT_ROOT"
    cd "$PROJECT_ROOT"
elif [ -d "$(pwd)/scripts" ]; then
    PROJECT_ROOT="$(pwd)"
    print_success "Project repository found at: $PROJECT_ROOT"
else
    print_warning "Project repository not found at expected locations"
    print_info "Creating working directory at /home/ec2-user/hbase-analysis"
    mkdir -p /home/ec2-user/hbase-analysis
    PROJECT_ROOT="/home/ec2-user/hbase-analysis"
    cd "$PROJECT_ROOT"
    print_info "You may need to download additional scripts manually"
fi

# Step 5: Clone HBase source repositories
print_header "Step 5: Cloning HBase Source Repositories"

# Create directory for repositories
if [ ! -d "/opt/hbase-repositories" ]; then
    print_info "Creating /opt/hbase-repositories directory..."
    sudo mkdir -p /opt/hbase-repositories
    sudo chown $(whoami):$(whoami) /opt/hbase-repositories
    print_success "Directory created"
fi

# Clone HBase repository with EMR version awareness
print_info "Cloning HBase repository for EMR version: $EMR_VERSION"
if [ -d "/opt/hbase-repositories/hbase" ]; then
    print_warning "HBase repository already exists, skipping clone"
else
    if [ -f "$PROJECT_ROOT/scripts/repository-management/clone-repos-emr.sh" ]; then
        sh "$PROJECT_ROOT/scripts/repository-management/clone-repos-emr.sh" \
            --emr-version "$EMR_VERSION" \
            --non-interactive || {
            print_error "Failed to clone HBase repository"
            exit 1
        }
        print_success "HBase repository cloned successfully"
    else
        print_warning "clone-repos-emr.sh not found, cloning HBase manually..."
        cd /opt/hbase-repositories
        
        # Look up HBase version from emr-hbase-version.txt
        VERSION_FILE="$SCRIPT_DIR/emr-hbase-version.txt"
        if [ -f "$VERSION_FILE" ]; then
            print_info "Looking up HBase version for $EMR_VERSION..."
            HBASE_VERSION=$(grep "^$EMR_VERSION" "$VERSION_FILE" | awk '{print $2}')
            
            if [ -n "$HBASE_VERSION" ]; then
                HBASE_BRANCH="branch-$HBASE_VERSION"
                print_success "Found HBase version: $HBASE_VERSION (branch: $HBASE_BRANCH)"
            else
                print_error "EMR version $EMR_VERSION not found in version mapping file"
                print_error "Please check $VERSION_FILE for supported EMR versions"
                print_info ""
                print_info "Supported EMR versions:"
                print_info "  EMR 7.x: emr-7.0.0 through emr-7.12.0"
                print_info "  EMR 6.x: emr-6.0.0 through emr-6.15.0"
                print_info ""
                print_info "Example: --emr-version emr-7.12.0"
                exit 1
            fi
        else
            print_error "Version mapping file not found at $VERSION_FILE"
            print_error "Cannot determine correct HBase version without mapping file"
            print_info ""
            print_info "The emr-hbase-version.txt file should be located at:"
            print_info "  $VERSION_FILE"
            print_info ""
            print_info "This file is required to map EMR versions to HBase versions"
            exit 1
        fi
        
        print_info "Cloning Apache HBase ($HBASE_BRANCH)..."
        git clone https://github.com/apache/hbase.git
        cd hbase
        git checkout "$HBASE_BRANCH"
        print_success "HBase repository cloned successfully"
        cd "$PROJECT_ROOT"
    fi
fi

# Clone HBase Operator Tools
print_info "Cloning HBase Operator Tools..."
if [ -d "/opt/hbase-repositories/hbase-operator-tools" ]; then
    print_warning "HBase Operator Tools already exists, skipping clone"
else
    cd /opt/hbase-repositories
    git clone https://github.com/apache/hbase-operator-tools.git
    cd hbase-operator-tools
    git checkout master
    print_success "HBase Operator Tools cloned successfully"
    cd "$PROJECT_ROOT"
fi

# Step 6: Get OpenSearch endpoint
print_header "Step 6: Retrieving OpenSearch Endpoint"

print_info "Querying CloudFormation stack: $STACK_NAME"
OPENSEARCH_ENDPOINT=$(aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$AWS_REGION" \
    --query 'Stacks[0].Outputs[?OutputKey==`OpenSearchDomainEndpoint`].OutputValue' \
    --output text 2>/dev/null) || {
    print_error "Failed to retrieve OpenSearch endpoint from CloudFormation"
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

# Step 7: Configure MCP servers
print_header "Step 7: Configuring MCP Servers"

print_info "Creating Kiro settings directory..."
mkdir -p ~/.kiro/settings

print_info "Creating MCP configuration..."
cat > ~/.kiro/settings/mcp.json << EOF
{
  "mcpServers": {
    "opensearch-mcp-server": {
      "command": "uvx",
      "args": [
        "opensearch-mcp-server-py"
      ],
      "env": {
        "OPENSEARCH_URL": "$OPENSEARCH_ENDPOINT",
        "AWS_REGION": "$AWS_REGION"
      }
    }
  }
}
EOF

print_success "MCP configuration created at ~/.kiro/settings/mcp.json"

# Verify MCP server status (only if Kiro CLI is installed)
if command -v kiro-cli &> /dev/null; then
    print_info "Verifying MCP server configuration..."
    set +e
    trap - ERR
    kiro-cli mcp status --name opensearch-mcp-server &> /dev/null
    MCP_STATUS_EXIT_CODE=$?
    trap 'handle_error $? $LINENO' ERR
    set -e

    if [ $MCP_STATUS_EXIT_CODE -eq 0 ]; then
        print_success "MCP server configuration verified"
    else
        print_warning "MCP server status check failed (may require Kiro CLI login)"
        print_info "This is not critical - MCP server will be available after login"
    fi

    # Enable knowledge feature
    print_info "Enabling Kiro CLI knowledge feature..."
    set +e
    trap - ERR
    kiro-cli settings chat.enableKnowledge true
    KNOWLEDGE_EXIT_CODE=$?
    trap 'handle_error $? $LINENO' ERR
    set -e

    if [ $KNOWLEDGE_EXIT_CODE -eq 0 ]; then
        print_success "Knowledge feature enabled"
    else
        print_warning "Failed to enable knowledge feature (may require Kiro CLI login)"
        print_info "You can enable it later by running:"
        print_info "  kiro-cli settings chat.enableKnowledge true"
    fi

    # Automatically add HBase repositories to Kiro CLI knowledge base
    print_info "Adding HBase repositories to Kiro CLI knowledge base..."
    set +e
    trap - ERR

     # Add HBase Operator Tools
    print_info "  Adding HBase Operator Tools..."
    echo '/knowledge add --name "HBase operational tools" --path "/opt/hbase-repositories/hbase-operator-tools"' | kiro-cli &> /dev/null
    HBASE_TOOLS_KB_EXIT_CODE=$?
    
    if [ $HBASE_TOOLS_KB_EXIT_CODE -eq 0 ]; then
        print_success "  HBase Operator Tools added to knowledge base"
    else
        print_warning "  Failed to add HBase Operator Tools (exit code: $HBASE_TOOLS_KB_EXIT_CODE)"
    fi

    # Add Apache HBase source code
    print_info "  Adding Apache HBase source code..."
    echo '/knowledge add --name "Apache HBase source code" --path "/opt/hbase-repositories/hbase"' | kiro-cli &> /dev/null
    HBASE_KB_EXIT_CODE=$?
    
    if [ $HBASE_KB_EXIT_CODE -eq 0 ]; then
        print_success "  Apache HBase source code added to knowledge base"
    else
        print_warning "  Failed to add Apache HBase source code (exit code: $HBASE_KB_EXIT_CODE)"
    fi
    
    trap 'handle_error $? $LINENO' ERR
    set -e
    
    if [ $HBASE_KB_EXIT_CODE -eq 0 ] && [ $HBASE_TOOLS_KB_EXIT_CODE -eq 0 ]; then
        print_success "Both HBase repositories added to Kiro CLI knowledge base"
        
        # Show configured knowledge bases
        print_info "Configured knowledge bases:"
        set +e
        trap - ERR
        echo '/knowledge show' | kiro-cli 2>/dev/null | grep -E "(Apache HBase|HBase operational)" || {
            print_info "  - Apache HBase source code: /opt/hbase-repositories/hbase"
            print_info "  - HBase operational tools: /opt/hbase-repositories/hbase-operator-tools"
        }
        trap 'handle_error $? $LINENO' ERR
        set -e
    else
        print_warning "Failed to add one or both HBase repositories to knowledge base"
        print_info "This may be due to Kiro CLI requiring login or authentication"
        print_info ""
        print_info "You can add them manually later by running:"
        print_info "  kiro-cli settings chat.enableKnowledge true"
        print_info "  kiro-cli"
        print_info "  /knowledge add --name \"Apache HBase source code\" --path /opt/hbase-repositories/hbase"
        print_info "  /knowledge add --name \"HBase operational tools\" --path /opt/hbase-repositories/hbase-operator-tools"
        print_info "  /knowledge show"
    fi
else
    print_warning "Kiro CLI not installed - skipping MCP verification and knowledge feature setup"
    print_info "After installing Kiro CLI, you can:"
    print_info "  1. Verify MCP: kiro-cli mcp status --name opensearch-mcp-server"
    print_info "  2. Enable knowledge: kiro-cli settings chat.enableKnowledge true"
    print_info "  3. Add HBase source code repos: /knowledge add -n \"Apache HBase source code\" -p /opt/hbase-repositories/hbase"
    print_info "  4. Add HBase operational tools repos: /knowledge add -n \"HBase operational tools\" -p /opt/hbase-repositories/hbase-operator-tools"
fi

# Step 8: Install Python dependencies
print_header "Step 8: Installing Python Dependencies"

cd "$PROJECT_ROOT"

# Verify Python version
PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
print_info "Python version: $PYTHON_VERSION"

# Install pip if needed
if ! command -v pip3 &> /dev/null; then
    print_info "Installing pip..."
    sudo dnf install python3-pip -y
    print_success "pip installed"
fi

# Upgrade pip
print_info "Upgrading pip..."
python3 -m pip install --upgrade pip --user

# Install requirements
if [ -f "$PROJECT_ROOT/requirements.txt" ]; then
    print_info "Installing Python packages from requirements.txt..."
    set +e
    trap - ERR
    pip3 install --user -r "$PROJECT_ROOT/requirements.txt"
    PIP_EXIT_CODE=$?
    trap 'handle_error $? $LINENO' ERR
    set -e

    if [ $PIP_EXIT_CODE -ne 0 ]; then
        print_warning "Some Python packages may have failed to install"
        print_info "Continuing with manual installation of core packages..."
    fi
else
    print_warning "requirements.txt not found at $PROJECT_ROOT/requirements.txt"
    print_info "Installing core Python packages manually..."
fi

# Install core packages directly (whether requirements.txt exists or not)
print_info "Installing core Python packages..."
pip3 install --user boto3 opensearch-py requests-aws4auth sentence-transformers torch numpy requests

# Verify installations
print_info "Verifying Python package installations..."
set +e
trap - ERR
python3 -c "import boto3, opensearchpy, sentence_transformers, torch, numpy, requests" 2>/dev/null
VERIFY_EXIT_CODE=$?
trap 'handle_error $? $LINENO' ERR
set -e

if [ $VERIFY_EXIT_CODE -eq 0 ]; then
    print_success "All Python packages installed successfully"
else
    print_warning "Some Python packages may not be installed correctly"
    print_info "This may not be critical if you're not processing logs immediately"
    print_info ""
    print_info "To verify package installation, run:"
    print_info "  python3 -c \"import boto3, opensearchpy, sentence_transformers, torch, numpy, requests\""
    print_info ""
    print_info "To install missing packages individually:"
    print_info "  pip3 install --user boto3 opensearch-py sentence-transformers torch numpy requests"
fi

# Step 9: Final verification
print_header "Step 9: Final Verification"

print_info "Checking installed components..."

# Check uv
if command -v uv &> /dev/null; then
    print_success "uv: $(uv --version)"
else
    print_error "uv: Not found"
fi

# Check Kiro CLI
if command -v kiro-cli &> /dev/null; then
    print_success "Kiro CLI: Installed"
else
    print_error "Kiro CLI: Not found"
fi

# Check HBase repositories
if [ -d "/opt/hbase-repositories/hbase" ]; then
    print_success "HBase repository: Cloned"
else
    print_error "HBase repository: Not found"
fi

if [ -d "/opt/hbase-repositories/hbase-operator-tools" ]; then
    print_success "HBase Operator Tools: Cloned"
else
    print_error "HBase Operator Tools: Not found"
fi

# Check MCP configuration
if [ -f ~/.kiro/settings/mcp.json ]; then
    print_success "MCP configuration: Created"
else
    print_error "MCP configuration: Not found"
fi

# Summary
print_header "Setup Complete!"

echo ""
print_success "System setup completed successfully!"
echo ""
print_info "Next steps:"
print_info "  1. If you skipped Kiro login, run: kiro-cli login --use-device-flow"
print_info "  2. Start Kiro CLI: kiro-cli"
print_info "  3. Process your HBase logs (see Quick Start guide)"
echo ""
print_info "Configuration summary:"
print_info "  OpenSearch Endpoint: $OPENSEARCH_ENDPOINT"
print_info "  HBase Repositories: /opt/hbase-repositories/"
print_info "  Knowledge Bases: Automatically configured for Kiro CLI"
print_info "  MCP Config: ~/.kiro/settings/mcp.json"
print_info "  Project Root: $PROJECT_ROOT"
echo ""
print_info "For troubleshooting, see: docs/guides/SYSTEM-SETUP.md"
echo ""
