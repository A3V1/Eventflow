# EventFlow on AWS

This is a disposable, single-region demo. The gateway, publisher, five workers, PostgreSQL, Kafka, Redis and monitoring tools share one EC2 instance. Payments and notifications remain simulated. A host failure affects the whole system. There are no automatic backups or failover.

**Creating the stack incurs AWS charges.** Review EC2, EBS, public IPv4, S3 and transfer costs for your region in the [AWS Pricing Calculator](https://calculator.aws/). The stack keeps running after you close the tunnel, even if application setup fails. [Delete it](#delete-the-demo) when finished.

## Build locally

From the repository root, use Go 1.26+ and tar. Windows users can use the included launcher, which also recognizes the workspace's portable Go installation.

```powershell
.\cloud.cmd
```

On Linux or macOS, use PowerShell 7 and replace `.\cloud.cmd` with `pwsh -File ./scripts/aws.ps1` throughout. The default action builds `artifacts/aws/eventflow.tar.gz` without contacting AWS. It includes a Linux amd64 executable, the runtime configuration, two shell scripts and a small Dockerfile. It excludes the source tree, local environment files and credentials.

## Create the demo

Install the [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) and the [Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html). Select a profile and region in your AWS CLI configuration. Keep the same settings for every command, including deletion.

Use an account where you can create and delete the [CloudFormation resources](stack.yaml), create and pass the instance role, read the Amazon Linux AMI parameter, upload and delete release objects, run SSM commands and start sessions. Limit shell and Run Command access to trusted operators. Both allow administrative access to the host.

```powershell
aws sts get-caller-identity
aws configure list
```

Check the account and region above before creating the billable stack.

```powershell
.\cloud.cmd -Action Create
```

The default stack name is `eventflow-demo`. To use another name, pass `-Stack eventflow-myname` to every launcher command and substitute that name in the AWS CLI commands below.

- CloudFormation creates a dedicated VPC and subnet, a `t3.medium` Amazon Linux host, an encrypted 30 GiB root disk, an instance role and a private S3 bucket. The public IPv4 address supports outbound connections. The security group allows HTTPS egress and has no inbound rules.
- The [launcher](../../scripts/aws.ps1) waits for Systems Manager, uploads the package, then uses Run Command to verify its SHA-256 digest before extraction. It deletes the uploaded object after the deployment attempt. An expiry rule covers interrupted runs.
- The [installer](install.sh) sets up Docker and a checksum-pinned Compose plugin. The [startup script](start.sh) generates credentials on the host, starts the [cloud configuration](compose.yaml) and checks gateway readiness. PostgreSQL and Kafka use Docker volumes on the root disk.

## Connect and verify

Open an administrative session, then run the Linux command below on the host. Only display credentials in a private session. Session logging, if enabled for the account, can capture terminal output.

```powershell
.\cloud.cmd -Action Shell
```

```sh
sudo grep -E '^(API_KEY|ADMIN_KEY)=' /opt/eventflow/.env
exit
```

Back on your workstation, leave this [port forwarding session](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-sessions-start.html#sessions-remote-port-forwarding) open.

```powershell
.\cloud.cmd -Action Tunnel
```

Open [EventFlow](http://127.0.0.1:18080/), choose **Connection settings** and replace both local defaults with the generated keys. Place a test order and watch it reach **Confirmed**. Reloading the page clears the custom keys. For Grafana, open a second tunnel with `-Port 3000 -LocalPort 13000` and use the username `admin` with `GRAFANA_PASSWORD` from the same host file.

For a full checkout, refund, replay and ingestion test, run the following in a second PowerShell 7 window. The test writes simulated orders and restores stock. Leave one unit available and avoid concurrent traffic.

```powershell
./scripts/smoke.ps1 -BaseUrl http://127.0.0.1:18080 -ApiKey (Read-Host 'API key' -MaskInput) -AdminKey (Read-Host 'Admin key' -MaskInput)
```

## Update or troubleshoot

Run `.\cloud.cmd -Action Deploy` to rebuild and update the application on the existing host. Verify an earlier order is still visible. This preserves credentials and volumes. Infrastructure changes to `stack.yaml` require a separate CloudFormation operation. Review replacement risk before changing the host.

If setup fails, check stack events with `aws cloudformation describe-stack-events --stack-name eventflow-demo`. For a completed stack, inspect the printed command ID in Systems Manager Run Command. From a shell on the host, use `sudo docker ps -a` and `sudo docker logs --tail 50 eventflow-aws-gateway-1`. Avoid printing the full Compose configuration because it includes credentials.

## Delete the demo

Close tunnels with Ctrl+C. Check the account, region and stack name again. **Deletion permanently removes the demo database, Kafka logs and generated keys.** If an interrupted upload left an object in the stack's bucket, inspect the `releases/` prefix and remove that release before retrying deletion.

```powershell
aws sts get-caller-identity
aws cloudformation describe-stacks --stack-name eventflow-demo --query 'Stacks[0].StackId'
aws cloudformation delete-stack --stack-name eventflow-demo
aws cloudformation wait stack-delete-complete --stack-name eventflow-demo
```
