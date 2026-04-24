#!/usr/bin/env python3
"""
EMR Cluster Log Collection Wizard V2 - No subprocess calls.

This wizard uses boto3 SDK and EMR steps to collect HBase logs and diagnostics
without any subprocess calls. All operations use native Python libraries.

Note: EMR refers to Amazon EMR (Amazon Elastic MapReduce).
Note: S3 refers to Amazon Simple Storage Service.
"""

import os
import sys
import re
import signal
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict, Any

try:
    import boto3
    from botocore.exceptions import ClientError, NoCredentialsError
except ImportError:
    print("Error: boto3 is required. Install with: pip install boto3")
    sys.exit(1)

try:
    import psutil
except ImportError:
    print("Warning: psutil not installed. Process checking will be limited.")
    print("Install with: pip install psutil")
    psutil = None


class EMRClusterWizardV2:
    """
    Interactive wizard for collecting HBase logs using EMR steps (no subprocess).
    
    This wizard:
    1. Uses boto3 for all AWS operations
    2. Submits EMR steps for HBase/HDFS diagnostics
    3. Collects logs from S3
    4. No subprocess calls - all native Python
    """
    
    def __init__(self, verbose: bool = True):
        """Initialize the EMR cluster wizard."""
        self.verbose = verbose
        self.job_flow_id = None
        self.s3_bucket = None
        self.s3_client = None
        self.emr_client = None
        self.lookback_hours = 4  # Default lookback hours for log collection
        
        # Set up signal handler for graceful Ctrl+C handling
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        # Terminal formatting
        self.colors = {
            'header': '\033[95m',
            'blue': '\033[94m',
            'cyan': '\033[96m',
            'green': '\033[92m',
            'yellow': '\033[93m',
            'red': '\033[91m',
            'bold': '\033[1m',
            'bright_green': '\033[1;92m',
            'bright_red': '\033[1;91m',
            'bright_yellow': '\033[1;93m',
            'bright_blue': '\033[1;94m',
            'end': '\033[0m'
        }
        
        self.use_colors = self._supports_color()
    
    def _supports_color(self) -> bool:
        """Check if terminal supports ANSI color codes."""
        return (
            hasattr(sys.stdout, 'isatty') and sys.stdout.isatty() and
            os.environ.get('TERM') != 'dumb' and
            sys.platform != 'win32' and
            not os.environ.get('NO_COLOR')
        )
    
    def _colorize(self, text: str, color: str) -> str:
        """Apply color formatting to text if supported."""
        if not self.use_colors:
            return text
        return f"{self.colors.get(color, '')}{text}{self.colors['end']}"
    
    def _print_header(self, text: str):
        """Print a formatted header."""
        print()
        print("=" * 70)
        print(self._colorize(text.center(70), 'header'))
        print("=" * 70)
        print()
    
    def _print_section(self, text: str):
        """Print a formatted section header."""
        print()
        print(self._colorize(f">>> {text}", 'blue'))
        print("-" * (len(text) + 4))
    
    def _print_success(self, text: str):
        """Print success message."""
        print(self._colorize(f"✓ {text}", 'bright_green'))
    
    def _print_warning(self, text: str):
        """Print warning message."""
        print(self._colorize(f"⚠ {text}", 'bright_yellow'))
    
    def _print_error(self, text: str):
        """Print error message."""
        print(self._colorize(f"✗ {text}", 'bright_red'))
    
    def _print_info(self, text: str):
        """Print info message."""
        print(self._colorize(f"ℹ {text}", 'bright_blue'))
    
    def _print_step(self, step_num: int, total_steps: int, text: str):
        """Print step progress."""
        step_text = f"[{step_num}/{total_steps}]"
        print(self._colorize(f"{step_text} {text}", 'bold'))
    
    def _signal_handler(self, signum, frame):
        """Handle signals gracefully."""
        print("\n")
        self._print_warning("Operation interrupted by user")
        sys.exit(130)
    
    def _prompt_input(self, prompt: str, default: Optional[str] = None) -> str:
        """Prompt user for input with optional default."""
        if default:
            full_prompt = f"{prompt} [{self._colorize(default, 'cyan')}]: "
        else:
            full_prompt = f"{prompt}: "
        
        try:
            user_input = input(self._colorize(full_prompt, 'bold')).strip()
            return user_input if user_input else (default or "")
        except (KeyboardInterrupt, EOFError):
            self._signal_handler(signal.SIGINT, None)
    
    def _prompt_yes_no(self, prompt: str, default: bool = True) -> bool:
        """Prompt user for yes/no input."""
        default_text = "Y/n" if default else "y/N"
        full_prompt = f"{prompt} ({default_text})"
        
        while True:
            try:
                response = input(self._colorize(f"{full_prompt}: ", 'bold')).strip().lower()
                
                if not response:
                    return default
                
                if response in ['y', 'yes', 'true', '1']:
                    return True
                elif response in ['n', 'no', 'false', '0']:
                    return False
                else:
                    self._print_warning("Please enter 'y' for yes or 'n' for no")
                    
            except (KeyboardInterrupt, EOFError):
                self._signal_handler(signal.SIGINT, None)
    
    def _check_hbase_processes(self) -> bool:
        """Check if HBase processes are running using psutil."""
        if not psutil:
            self._print_warning("psutil not available, skipping process check")
            return True
        
        try:
            hbase_processes = []
            for proc in psutil.process_iter(['name', 'cmdline']):
                try:
                    cmdline = ' '.join(proc.info['cmdline'] or [])
                    if 'HMaster' in cmdline or 'HRegionServer' in cmdline:
                        hbase_processes.append(proc.info['name'])
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
            
            if hbase_processes:
                self._print_success(f"Found {len(hbase_processes)} HBase processes running")
                return True
            else:
                self._print_warning("No HBase processes detected")
                return False
        except Exception as e:
            self._print_warning(f"Could not check processes: {e}")
            return True
    
    def _check_command_available(self, command: str) -> bool:
        """Check if a command is available using shutil.which."""
        return shutil.which(command) is not None
    
    def _setup_aws_clients(self) -> bool:
        """Set up AWS clients (S3 and EMR)."""
        try:
            self.s3_client = boto3.client('s3')
            self.emr_client = boto3.client('emr')
            
            # Test credentials by listing buckets
            self.s3_client.list_buckets()
            self._print_success("AWS credentials validated")
            return True
        except NoCredentialsError:
            self._print_error("AWS credentials not found")
            print("Please configure AWS credentials using one of:")
            print("  • AWS CLI: aws configure")
            print("  • Environment variables: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY")
            print("  • IAM role (if running on EC2)")
            return False
        except Exception as e:
            self._print_error(f"AWS setup failed: {e}")
            return False
    
    def _get_cluster_info(self) -> Optional[Dict[str, Any]]:
        """Get cluster information using boto3 EMR client."""
        try:
            self._print_info("Getting cluster information from EMR...")
            
            response = self.emr_client.describe_cluster(ClusterId=self.job_flow_id)
            cluster = response.get('Cluster', {})
            
            self._print_success(f"Cluster found: {cluster.get('Name', 'Unknown')}")
            return cluster
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ClusterNotFound':
                self._print_error(f"Cluster {self.job_flow_id} not found")
            else:
                self._print_error(f"Error getting cluster info: {e}")
            return None
        except Exception as e:
            self._print_error(f"Error getting cluster info: {e}")
            return None
    
    def _upload_script_to_s3(self, script_path: str) -> Optional[str]:
        """Upload the diagnostic script to S3."""
        try:
            script_name = os.path.basename(script_path)
            s3_key = f"emr-scripts/{self.job_flow_id}/{script_name}"
            
            self._print_info(f"Uploading script to s3://{self.s3_bucket}/{s3_key}")
            
            self.s3_client.upload_file(script_path, self.s3_bucket, s3_key,
                                      ExtraArgs={'ServerSideEncryption': 'AES256'})
            
            s3_uri = f"s3://{self.s3_bucket}/{s3_key}"
            self._print_success(f"Script uploaded: {s3_uri}")
            return s3_uri
        except Exception as e:
            self._print_error(f"Failed to upload script: {e}")
            return None
    
    def _submit_diagnostic_step(self, script_s3_uri: str) -> Optional[str]:
        """Submit EMR step to run diagnostic script using script-runner.jar."""
        try:
            self._print_info("Submitting EMR step for HBase diagnostics...")
            self._print_info(f"Lookback hours for log collection: {self.lookback_hours}")
            
            step_config = {
                'Name': f'HBase Diagnostics Collection - {datetime.now().strftime("%Y%m%d-%H%M%S")}',
                'ActionOnFailure': 'CONTINUE',
                'HadoopJarStep': {
                    'Jar': 's3://us-east-1.elasticmapreduce/libs/script-runner/script-runner.jar',
                    'Args': [
                        script_s3_uri,
                        self.s3_bucket,
                        self.job_flow_id,
                        str(self.lookback_hours)  # Pass lookback hours as third argument
                    ]
                }
            }
            
            response = self.emr_client.add_job_flow_steps(
                JobFlowId=self.job_flow_id,
                Steps=[step_config]
            )
            
            step_id = response['StepIds'][0]
            self._print_success(f"Step submitted: {step_id}")
            return step_id
        except Exception as e:
            self._print_error(f"Failed to submit step: {e}")
            return None
    
    def _wait_for_step_completion(self, step_id: str, timeout: int = 7200) -> bool:
        """Wait for EMR step to complete using boto3 waiter (no sleep)."""
        try:
            self._print_info(f"Waiting for step {step_id} to complete...")
            self._print_info("This may take some time for large clusters...")
            
            # Use boto3 waiter for event-driven polling (no sleep)
            waiter = self.emr_client.get_waiter('step_complete')
            
            # Configure waiter with custom delay and max attempts
            # Delay: 30 seconds between checks
            # Max attempts: timeout / delay
            max_attempts = timeout // 30
            
            try:
                waiter.wait(
                    ClusterId=self.job_flow_id,
                    StepId=step_id,
                    WaiterConfig={
                        'Delay': 30,  # Check every 30 seconds
                        'MaxAttempts': max_attempts
                    }
                )
                
                # Waiter succeeded, check final status
                response = self.emr_client.describe_step(
                    ClusterId=self.job_flow_id,
                    StepId=step_id
                )
                
                step = response.get('Step', {})
                status = step.get('Status', {})
                state = status.get('State', 'UNKNOWN')
                
                if state == 'COMPLETED':
                    self._print_success("Step completed successfully")
                    return True
                else:
                    failure_details = status.get('FailureDetails', {})
                    reason = failure_details.get('Reason', 'Unknown')
                    self._print_error(f"Step {state.lower()}: {reason}")
                    return False
                    
            except Exception as waiter_error:
                # Waiter failed or timed out
                error_msg = str(waiter_error)
                
                if 'Max attempts exceeded' in error_msg:
                    self._print_error(f"Step timed out after {timeout} seconds")
                else:
                    # Check current status
                    response = self.emr_client.describe_step(
                        ClusterId=self.job_flow_id,
                        StepId=step_id
                    )
                    
                    step = response.get('Step', {})
                    status = step.get('Status', {})
                    state = status.get('State', 'UNKNOWN')
                    failure_details = status.get('FailureDetails', {})
                    reason = failure_details.get('Reason', 'Unknown')
                    
                    self._print_error(f"Step {state.lower()}: {reason}")
                
                return False
                
        except Exception as e:
            self._print_error(f"Error waiting for step: {e}")
            return False
    
    def show_welcome_screen(self):
        """Display welcome screen and introduction."""
        self._print_header("EMR Cluster Log Collection Wizard V2")
        
        print(self._colorize("Welcome to the EMR Cluster Log Collection Wizard!", 'bold'))
        print()
        print("This wizard submits an EMR step to collect HBase diagnostics and logs.")
        print("All collection happens on the EMR cluster and results are stored in S3.")
        print()
        print(self._colorize("What this wizard does:", 'bold'))
        print("  • Submits EMR step to run diagnostic script on the cluster")
        print("  • Collects HBase HBCK report, meta table, and directory paths")
        print("  • Copies HBase logs from EMR log location to your S3 bucket")
        print("  • All results stored in S3 for easy access")
        print()
        print(self._colorize("What you'll need:", 'bold'))
        print("  • EMR cluster ID (j-XXXXXXXXXXXXX)")
        print("  • S3 bucket for storing results")
        print("  • AWS credentials with EMR and S3 permissions")
        print()
        
        if not self._prompt_yes_no("Ready to begin", True):
            self._print_info("Wizard cancelled. Run again when ready.")
            sys.exit(0)
    
    def _get_job_flow_id(self) -> Optional[str]:
        """Prompt for job flow ID."""
        # Check environment variable
        job_flow_id = os.environ.get('AWS_EMR_CLUSTER_ID')
        if job_flow_id:
            self._print_success(f"Found Job Flow ID in environment: {job_flow_id}")
            return job_flow_id
        
        # Prompt user
        while True:
            job_flow_id = self._prompt_input("Enter Job Flow ID (j-XXXXXXXXXXXXX)").strip()
            
            if not job_flow_id:
                if not self._prompt_yes_no("Job Flow ID is required. Continue", True):
                    return None
                continue
            
            # Validate format (allow alphanumeric, case-insensitive, flexible length)
            if not re.match(r'^j-[A-Za-z0-9]+$', job_flow_id):
                self._print_warning("Invalid format. Expected: j-XXXXXXXXXXXXX (alphanumeric)")
                continue
            
            return job_flow_id
    
    def _prompt_s3_bucket(self) -> Optional[str]:
        """Prompt for S3 bucket for uploads."""
        print()
        print("Enter the S3 bucket where collected files should be stored.")
        print()
        
        while True:
            bucket = self._prompt_input("S3 bucket name").strip()
            
            if not bucket:
                if not self._prompt_yes_no("S3 bucket is required. Continue", True):
                    return None
                continue
            
            # Remove s3:// prefix if present
            if bucket.startswith('s3://'):
                bucket = bucket[5:]
            
            # Remove trailing slash
            bucket = bucket.rstrip('/')
            
            # Validate bucket exists and is accessible
            try:
                self.s3_client.head_bucket(Bucket=bucket)
                self._print_success(f"S3 bucket validated: {bucket}")
                return bucket
            except ClientError as e:
                error_code = e.response['Error']['Code']
                if error_code == '404':
                    self._print_error(f"Bucket '{bucket}' does not exist")
                elif error_code == '403':
                    self._print_error(f"Access denied to bucket '{bucket}'")
                else:
                    self._print_error(f"Error accessing bucket: {e}")
                
                if not self._prompt_yes_no("Try again", True):
                    return None
    
    def _prompt_lookback_hours(self) -> int:
        """Prompt for log collection lookback hours."""
        print()
        print("Specify how many hours of HBase logs to collect from S3.")
        print("Logs are collected hourly, so this determines the time range.")
        print()
        
        while True:
            hours_str = self._prompt_input("Lookback hours", str(self.lookback_hours)).strip()
            
            try:
                hours = int(hours_str)
                if hours < 1:
                    self._print_warning("Lookback hours must be at least 1")
                    continue
                if hours > 168:  # 7 days
                    self._print_warning("Lookback hours should not exceed 168 (7 days)")
                    if not self._prompt_yes_no("Continue with this value", False):
                        continue
                
                self._print_success(f"Will collect logs from the last {hours} hours")
                return hours
            except ValueError:
                self._print_warning("Please enter a valid number")
                continue
    
    def run(self) -> bool:
        """Run the complete wizard workflow."""
        total_steps = 6
        
        try:
            # Step 1: Welcome screen
            self._print_step(1, total_steps, "Welcome and Introduction")
            self.show_welcome_screen()
            
            # Step 2: Get job flow ID
            self._print_step(2, total_steps, "Job Flow ID")
            self.job_flow_id = self._get_job_flow_id()
            if not self.job_flow_id:
                self._print_error("Job Flow ID required")
                return False
            
            # Step 3: Setup AWS clients
            self._print_step(3, total_steps, "AWS Configuration")
            if not self._setup_aws_clients():
                return False
            
            self.s3_bucket = self._prompt_s3_bucket()
            if not self.s3_bucket:
                self._print_error("S3 bucket required")
                return False
            
            # Step 3.5: Get lookback hours for log collection
            self.lookback_hours = self._prompt_lookback_hours()
            
            # Step 4: Get cluster info
            self._print_step(4, total_steps, "Cluster Information")
            cluster_info = self._get_cluster_info()
            if not cluster_info:
                return False
            
            # Step 5: Upload diagnostic script and submit EMR step
            self._print_step(5, total_steps, "Submit Diagnostic Step")
            
            # Find the diagnostic script
            script_dir = Path(__file__).parent
            script_path = script_dir / "emr_hbase_diagnostics.sh"
            
            if not script_path.exists():
                self._print_error(f"Diagnostic script not found: {script_path}")
                return False
            
            script_s3_uri = self._upload_script_to_s3(str(script_path))
            if not script_s3_uri:
                return False
            
            step_id = self._submit_diagnostic_step(script_s3_uri)
            if not step_id:
                return False
            
            # Step 6: Wait for step completion
            self._print_step(6, total_steps, "Wait for Collection to Complete")
            self._print_info("The EMR step will collect:")
            self._print_info("  • HBase HBCK report")
            self._print_info("  • HBase meta table scan")
            self._print_info("  • HBase root directory paths")
            self._print_info("  • HBase process information")
            self._print_info(f"  • HBase logs (last {self.lookback_hours} hours)")
            print()
            
            if not self._wait_for_step_completion(step_id):
                self._print_error("Diagnostic step failed")
                self._print_info("Check EMR step logs for details")
                return False
            
            # Display summary
            self._display_summary()
            
            return True
            
        except Exception as e:
            self._print_error(f"Wizard failed: {e}")
            return False
    
    def _display_summary(self):
        """Display collection summary."""
        self._print_section("Collection Summary")
        
        print(f"Job Flow ID: {self._colorize(self.job_flow_id, 'cyan')}")
        print(f"S3 Bucket: {self._colorize(self.s3_bucket, 'cyan')}")
        print(f"S3 Location: {self._colorize(f's3://{self.s3_bucket}/emr-logs/{self.job_flow_id}/', 'cyan')}")
        print(f"Lookback Hours: {self._colorize(str(self.lookback_hours), 'cyan')}")
        print()
        
        self._print_success("Collection completed successfully!")
        print()
        print("All files are available in S3:")
        print(f"  s3://{self.s3_bucket}/emr-logs/{self.job_flow_id}/")
        print()
        print("Collected data includes:")
        print("  • diagnostics/hbck_report.txt - HBase consistency check")
        print("  • diagnostics/hbase_meta.txt - Meta table scan")
        print("  • diagnostics/hbase_rootdir_paths.txt - Root directory listing")
        print("  • diagnostics/hbase_processes.txt - Process information")
        print("  • diagnostics/log_copy_summary.txt - Log collection summary")
        print(f"  • logs/nodes/ - HBase logs from all nodes (last {self.lookback_hours} hours)")
        print("  • manifest.json - Collection metadata")


def main():
    """Main entry point."""
    wizard = EMRClusterWizardV2(verbose=True)
    success = wizard.run()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
