# Package is local. Only Create provisions infrastructure.
param(
    [ValidateSet('Package','Create','Deploy','Shell','Tunnel')]
    [string]$Action = 'Package',
    [ValidatePattern('^eventflow-[a-z0-9-]+$')]
    [string]$Stack = 'eventflow-demo',
    [ValidateSet(8080,3000,9090,16686)]
    [int]$Port = 8080,
    [ValidateRange(1024,65535)]
    [int]$LocalPort = 18080
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$stage = Join-Path $root 'artifacts/aws'
$archive = Join-Path $stage 'eventflow.tar.gz'

function New-EventFlowRelease {
    $image = Join-Path $stage 'image'
    New-Item -ItemType Directory -Path $image -Force | Out-Null
    Copy-Item -LiteralPath (Join-Path $root 'deployments/aws/Dockerfile') -Destination $image
    $oldOS, $oldArch, $oldCgo = $env:GOOS, $env:GOARCH, $env:CGO_ENABLED
    Push-Location $root
    try {
        $env:GOOS = 'linux'
        $env:GOARCH = 'amd64'
        $env:CGO_ENABLED = '0'
        go build -trimpath -buildvcs=false -ldflags '-s -w' -o (Join-Path $image 'eventflow') ./cmd/eventflow
        if ($LASTEXITCODE) { throw 'Linux build failed' }
        # Include only runtime files, even when the checkout contains credentials.
        $files = @(
            'compose.yaml', 'deployments/aws/compose.yaml', 'deployments/aws/install.sh', 'deployments/aws/start.sh',
            'monitoring/prometheus.yml', 'monitoring/alerts.yml', 'monitoring/alerts.test.yml', 'monitoring/eventflow.json',
            'monitoring/provisioning/dashboards/eventflow.yml', 'monitoring/provisioning/datasources/prometheus.yml'
        )
        tar -czf $archive @files -C $stage image/Dockerfile image/eventflow
        if ($LASTEXITCODE) { throw 'Packaging failed' }
        Write-Host "Built $archive"
    } finally {
        Pop-Location
        $env:GOOS, $env:GOARCH, $env:CGO_ENABLED = $oldOS, $oldArch, $oldCgo
    }
}

function Invoke-EventFlowAws {
    & aws --no-cli-pager @args
    if ($LASTEXITCODE) { throw "AWS $($args[0]) $($args[1]) failed for $Stack" }
}

function Wait-EventFlowHost {
    $until = [datetime]::UtcNow.AddMinutes(5)
    do {
        $status = Invoke-EventFlowAws ssm describe-instance-information --filters "Key=InstanceIds,Values=$instance" --query 'InstanceInformationList[0].PingStatus' --output text
        if ($status -eq 'Online') { return }
        Start-Sleep -Seconds 5
    } while ([datetime]::UtcNow -lt $until)
    throw "Instance $instance did not connect to Systems Manager"
}

function Publish-EventFlowRelease {
    $key = 'releases/' + [guid]::NewGuid().ToString('N') + '.tar.gz'
    $digest = (Get-FileHash -Algorithm SHA256 -LiteralPath $archive).Hash.ToLowerInvariant()
    $parameters = Join-Path $stage 'command.json'
    $commands = @(
        'set -eu',
        'work=$(mktemp -d)',
        'trap ''rm -rf -- "$work"'' EXIT',
        'cd "$work"',
        "aws s3api get-object --region $region --bucket $bucket --key $key release.tar.gz >/dev/null",
        "echo '$digest  release.tar.gz' | sha256sum --check",
        'tar -xzf release.tar.gz',
        'bash deployments/aws/install.sh'
    )
    @{commands=$commands; executionTimeout=@('900')} | ConvertTo-Json | Set-Content -Encoding ascii -LiteralPath $parameters
    Invoke-EventFlowAws s3api put-object --bucket $bucket --key $key --body $archive | Out-Null
    try {
        $command = Invoke-EventFlowAws ssm send-command --instance-ids $instance --document-name AWS-RunShellScript --parameters "file://$parameters" --query 'Command.CommandId' --output text
        Write-Host "Deploying to $instance with SSM command $command"
        $until = [datetime]::UtcNow.AddMinutes(17)
        do {
            Start-Sleep -Seconds 5
            $run = Invoke-EventFlowAws ssm list-command-invocations --command-id $command --details --query 'CommandInvocations[0]' --output json | ConvertFrom-Json
            if ($run.Status -eq 'Success') { return }
            if ($run -and $run.Status -notin 'Pending','InProgress','Delayed') {
                throw "Deployment $($run.Status). $($run.CommandPlugins.Output)"
            }
        } while ([datetime]::UtcNow -lt $until)
        throw "Check SSM command $command for deployment status"
    } finally {
        Invoke-EventFlowAws s3api delete-object --bucket $bucket --key $key | Out-Null
    }
}

if ($Action -in 'Package','Create','Deploy') { New-EventFlowRelease }
if ($Action -eq 'Package') { return }
if ($Action -eq 'Create') {
    $template = Join-Path $root 'deployments/aws/stack.yaml'
    Write-Host "Creating billable AWS stack $Stack. Delete it when the demo is finished."
    Invoke-EventFlowAws cloudformation create-stack --stack-name $Stack --template-body "file://$template" --capabilities CAPABILITY_IAM
    Invoke-EventFlowAws cloudformation wait stack-create-complete --stack-name $Stack
}
$info = Invoke-EventFlowAws cloudformation describe-stacks --stack-name $Stack --query 'Stacks[0]' --output json | ConvertFrom-Json
$region = $info.StackId.Split(':')[3]
$instance = ($info.Outputs | Where-Object OutputKey -eq EventFlowInstance).OutputValue
$bucket = ($info.Outputs | Where-Object OutputKey -eq EventFlowBucket).OutputValue
if ($instance -notmatch '^i-[0-9a-f]+$' -or $bucket -notmatch '^[a-z0-9-]+$' -or $region -notmatch '^[a-z0-9-]+$') {
    throw "Missing or invalid EventFlow stack outputs in $Stack"
}
if ($Action -eq 'Shell') {
    Invoke-EventFlowAws ssm start-session --target $instance
} elseif ($Action -eq 'Tunnel') {
    Write-Host "Keep this session open for http://127.0.0.1:$LocalPort/"
    Invoke-EventFlowAws ssm start-session --target $instance --document-name AWS-StartPortForwardingSession --parameters "portNumber=$Port,localPortNumber=$LocalPort"
} else {
    try {
        Wait-EventFlowHost
        Publish-EventFlowRelease
    } catch {
        Write-Warning "The AWS stack $Stack is still provisioned. Retry with -Action Deploy or delete the stack to stop charges."
        throw
    }
    Write-Host "Gateway ready on $instance. Run -Action Shell for keys and -Action Tunnel for dashboard access."
}
