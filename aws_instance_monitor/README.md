# AWS Instance Monitor

This Python script monitors all running EC2 instances across all AWS regions in your account and provides daily reports.

## Features

- **Daily Monitoring**: Runs once per day at 8 AM UTC
- **Monitoring Only**: Reports on instances but does not terminate them automatically
- **Multi-region Support**: Monitors all AWS regions automatically
- **Instance Status Tracking**: Shows which instances are within or exceeding their keep time
- **Slack Notifications**: Posts instances exceeding their keep time to Slack
- **Flexible Keep Time**: Supports custom keep times via instance tags or defaults to 8 hours

## Prerequisites

- Python 3.x installed
- AWS credentials configured (e.g., via AWS CLI, environment variables, or IAM roles)
- Required Python packages: `boto3`, `tabulate`
- A Slack bot token with the `chat:write` scope, for a bot that can post to the channel

## Installation

1. Clone or download this repository.
2. Install dependencies:
   ```
   pip install boto3 tabulate
   ```

## Usage

### Local Execution

Run the script using Python:

```bash
# Daily report (default)
python aws_instance_monitor.py

# Exceeding instances report only
REPORT_TYPE=exceeding python aws_instance_monitor.py
```

### Environment Variables

- `REPORT_TYPE` - Set to `daily` for full report (default) or `exceeding` for exceeding-only report
- `SLACK_BOT_TOKEN` - Slack bot token to post with. Required when instances exceed their keep time; the run fails if it is missing or the post fails.
- `SLACK_CHANNEL` - Slack channel to post to. Default: `#releng-team`

### GitHub Actions

The script runs automatically via GitHub Actions:
- **Daily at 8 AM UTC**: Sends comprehensive report of all instances

You can also trigger it manually:
1. Go to Actions tab in GitHub
2. Select "Daily AWS Instance Monitor" workflow
3. Click "Run workflow"

## Report Details

## Instance Keep Time

The script uses the `keep` tag on EC2 instances to determine how long they should run:
- If `keep` tag exists: Uses the value (in hours)
- If no `keep` tag: Defaults to 8 hours

**Note:** This script is for monitoring only and does not terminate instances automatically. It will report on instances that exceed their keep time for manual review.

The script will output a table with the following columns:
- Instance ID
- Instance type
- Public IP
- JenkinsJobTag
- RunByUser
- keep
- Name
- Uptime (calculated as days, hours, and minutes since launch)
- Keep Status (whether the instance is within or exceeding its 'keep' time in hours)

Each row represents an instance, with tag values filled in or 'N/A' if the tag is missing.

## Output

The script will output a table with the following columns:
- **Region**: AWS region where the instance is running
- **Instance ID**: EC2 instance identifier
- **Instance type**: EC2 instance type (e.g., t3.micro, m5.large)
- **Public IP**: Public IP address (if assigned)
- **JenkinsJobTag**: Custom tag for Jenkins job identification
- **RunByUser**: User who launched the instance
- **keep**: Keep time in hours from the instance tag
- **Name**: Instance name from the Name tag
- **Uptime**: Time since instance launch (days, hours, minutes)
- **Keep Status**: Whether the instance is within or exceeding its keep time

Each row represents an instance, with tag values filled in or 'N/A' if the tag is missing.

## GitHub Actions Setup

The workflow is configured to run once a day at 8 AM UTC.

### Setting up Secrets

The workflow uses the `SLACK_BOT_TOKEN` organization secret. This repo must be in the list of repositories that can access it.

### AWS access

The workflow gets short-lived AWS credentials through OIDC, so there are no AWS keys in GitHub. It assumes the role `github-automation-aws-instance-monitor` in account 158855661827, which needs:

- The GitHub OIDC provider `token.actions.githubusercontent.com` in the account, with the audience `sts.amazonaws.com`
- A trust policy that allows only the `main` branch of this repo:
  ```json
  {
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Principal": {"Federated": "arn:aws:iam::158855661827:oidc-provider/token.actions.githubusercontent.com"},
        "Action": "sts:AssumeRoleWithWebIdentity",
        "Condition": {
          "StringEquals": {
            "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
            "token.actions.githubusercontent.com:sub": "repo:scylladb/github-automation:ref:refs/heads/main"
          }
        }
      }
    ]
  }
  ```
- A policy that allows only `ec2:DescribeRegions` and `ec2:DescribeInstances`

### Workflow Details

The workflow file is located at `.github/workflows/daily-aws-instance-monitor.yml`. It will:

1. Checkout the repository
2. Set up Python 3.x
3. Install required dependencies (`boto3`, `tabulate`)
4. Assume the AWS role through OIDC (skipped for a test message)
5. Run the script
6. Post instances exceeding keep time to Slack

You can also manually trigger the workflow from the Actions tab in GitHub.

## Notes

- Ensure your AWS credentials have the necessary permissions to describe EC2 instances across all regions
- The script monitors running instances only
- No instances are terminated automatically - this is a monitoring-only tool
- A Slack message is posted only when instances exceed their keep time
