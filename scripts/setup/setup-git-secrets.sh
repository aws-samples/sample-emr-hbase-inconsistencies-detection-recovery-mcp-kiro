#!/bin/bash
#
# Setup git-secrets for credential scanning
# This script installs git-secrets and configures it for the repository
#

set -e

echo "========================================="
echo "Git-Secrets Setup Script"
echo "========================================="
echo ""

# Check if git-secrets is already installed
if command -v git-secrets &> /dev/null; then
    echo "✓ git-secrets is already installed"
    git secrets --version
else
    echo "Installing git-secrets..."
    
    # Clone git-secrets repository
    TEMP_DIR=$(mktemp -d)
    cd "$TEMP_DIR"
    
    git clone https://github.com/awslabs/git-secrets.git
    cd git-secrets
    
    # Install git-secrets
    sudo make install
    
    # Cleanup
    cd ~
    rm -rf "$TEMP_DIR"
    
    echo "✓ git-secrets installed successfully"
fi

echo ""
echo "Configuring git-secrets for repository..."

# Get repository root
REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
cd "$REPO_ROOT"

# Install git-secrets hooks
git secrets --install --force

# Register AWS patterns
git secrets --register-aws

# Add custom patterns for additional security
echo "Adding custom patterns..."

# Prevent generic private keys
git secrets --add '[A-Za-z0-9+/]{40,}'

# Prevent email addresses that might be credentials
git secrets --add --allowed 'security@example\.com'
git secrets --add --allowed '@amazon\.com'

# Add patterns for common credential formats
git secrets --add 'password\s*=\s*["\'][^"\']+["\']'
git secrets --add 'api[_-]?key\s*=\s*["\'][^"\']+["\']'
git secrets --add 'secret[_-]?key\s*=\s*["\'][^"\']+["\']'
git secrets --add 'access[_-]?token\s*=\s*["\'][^"\']+["\']'

echo "✓ git-secrets configured successfully"

echo ""
echo "Scanning existing code..."

# Scan all files
if git secrets --scan; then
    echo "✓ No secrets found in current files"
else
    echo "⚠ Potential secrets detected! Please review the output above."
    exit 1
fi

echo ""
echo "Scanning git history..."

# Scan history (this may take a while)
if git secrets --scan-history; then
    echo "✓ No secrets found in git history"
else
    echo "⚠ Potential secrets detected in git history! Please review the output above."
    echo ""
    echo "To remove secrets from git history, consider using:"
    echo "  - git filter-branch"
    echo "  - BFG Repo-Cleaner"
    echo "  - git-filter-repo"
    exit 1
fi

echo ""
echo "========================================="
echo "Git-Secrets Setup Complete!"
echo "========================================="
echo ""
echo "Git-secrets will now automatically scan commits for secrets."
echo "To manually scan files, use: git secrets --scan"
echo "To scan history, use: git secrets --scan-history"
echo ""
echo "Pre-commit hook installed at: .git/hooks/pre-commit"
echo "Commit-msg hook installed at: .git/hooks/commit-msg"
echo "Prepare-commit-msg hook installed at: .git/hooks/prepare-commit-msg"
echo ""
