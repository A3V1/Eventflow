# This launcher only targets a project-local k3d cluster.
param(
    [ValidateSet('Up','Start','Stop','Status','Test','CheckScaling')]
    [string]$Action = 'Up',
    [ValidatePattern('^eventflow-[a-z0-9-]+$')]
    [string]$Cluster = 'eventflow-local',
    [switch]$PreloadKeda
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$previousPath = $env:PATH
$previousConfig = $env:KUBECONFIG
$dir = Join-Path $repo 'deployments/kubernetes'
$kedaVersion = '2.18.1'

function Invoke-ClusterTool([string]$Program) {
    & $Program @args
    if ($LASTEXITCODE) { throw "$Program failed during $Action. Check the command output above and run k3d cluster list." }
}

function Invoke-EventFlowKubectl {
    Invoke-ClusterTool kubectl -n eventflow @args
}

function Wait-EventFlowRollout {
    Invoke-EventFlowKubectl rollout status deployment -l app=eventflow --timeout=3m
    Invoke-EventFlowKubectl wait --for=condition=Ready scaledobjects --all --timeout=2m
    Invoke-EventFlowKubectl wait --for=condition=ScalingActive hpa --all --timeout=3m
}

function Import-KedaImages {
    # Some Docker Desktop installations can reach GHCR from the host only.
    # Export just this node's platform. The other layers may not exist locally.
    $platform = Invoke-ClusterTool docker version --format '{{.Server.Os}}/{{.Server.Arch}}'
    $images = foreach ($component in 'keda','keda-metrics-apiserver','keda-admission-webhooks') {
        "ghcr.io/kedacore/${component}:$kedaVersion"
    }
    $archive = Join-Path $configDir "keda-$kedaVersion.tar"
    foreach ($image in $images) { Invoke-ClusterTool docker pull -q $image }
    Invoke-ClusterTool docker image save "--platform=$platform" -o $archive @images
    Invoke-ClusterTool k3d image import $archive --mode direct -c $Cluster
}

function Install-EventFlow {
    if (!(Invoke-ClusterTool kubectl get namespace eventflow --ignore-not-found -o name)) {
        Invoke-ClusterTool kubectl create namespace eventflow
    }
    if (!(Invoke-EventFlowKubectl get secret database --ignore-not-found -o name)) {
        $password = [guid]::NewGuid().ToString('N')
        Invoke-EventFlowKubectl create secret generic database "--from-literal=password=$password"
    }
    if (!(Invoke-EventFlowKubectl get secret gateway-keys --ignore-not-found -o name)) {
        $api = if ($env:API_KEY) { $env:API_KEY } else { 'local-demo' }
        $admin = if ($env:ADMIN_KEY) { $env:ADMIN_KEY } else { 'local-admin' }
        Invoke-EventFlowKubectl create secret generic gateway-keys "--from-literal=api=$api" "--from-literal=admin=$admin"
    }
    Invoke-EventFlowKubectl apply -f (Join-Path $dir 'dependencies.yaml')

    $release = Invoke-ClusterTool helm list -n keda -o json | ConvertFrom-Json
    if ($release.chart -ne "keda-$kedaVersion" -or $release.status -ne 'deployed') {
        if ($PreloadKeda) { Import-KedaImages }
        Invoke-ClusterTool helm upgrade --install keda keda --namespace keda --create-namespace --repo https://kedacore.github.io/charts --version $kedaVersion --set image.pullPolicy=IfNotPresent --timeout 6m --wait
    }

    # A different tag for every build avoids reusing an old node-local image.
    $image = 'eventflow:local-' + [guid]::NewGuid().ToString('N').Substring(0,12)
    Invoke-ClusterTool docker build -t $image $repo
    Invoke-ClusterTool k3d image import $image --mode direct -c $Cluster
    foreach ($dependency in 'statefulset/db','statefulset/kafka','deployment/redis') {
        Invoke-EventFlowKubectl rollout status $dependency --timeout=5m
    }
    Invoke-ClusterTool helm upgrade --install eventflow (Join-Path $dir 'eventflow') --namespace eventflow --set-string "image=$image" --wait --timeout 5m --history-max 3
}

try {
    $env:PATH += [IO.Path]::PathSeparator + (Join-Path $repo '.tools')
    $configDir = Join-Path $repo '.kube'
    New-Item -ItemType Directory -Force -Path $configDir | Out-Null
    $env:KUBECONFIG = Join-Path $configDir "$Cluster.yaml"
    $clusters = Invoke-ClusterTool k3d cluster list -o json | ConvertFrom-Json
    $existing = $clusters | Where-Object name -eq $Cluster
    if (!$existing -and $Action -ne 'Up') { throw "Run the launcher without options to create $Cluster first." }
    if ($Action -eq 'Stop') {
        Invoke-ClusterTool k3d cluster stop $Cluster
        return
    }
    if (!$existing) {
        Invoke-ClusterTool k3d cluster create $Cluster --image rancher/k3s:v1.35.2-k3s1 --api-port 127.0.0.1:16543 --port '127.0.0.1:8080:30080@server:0' --k3s-arg '--disable=traefik,servicelb@server:0' --kubeconfig-update-default=false --kubeconfig-switch-context=false --timeout 5m
    } elseif (!$existing.serversRunning) {
        if ($Action -notin 'Up','Start') { throw "The cluster is stopped. Run with -Action Start." }
        Invoke-ClusterTool k3d cluster start $Cluster
    }
    $config = Invoke-ClusterTool k3d kubeconfig get $Cluster
    $config | Set-Content -LiteralPath $env:KUBECONFIG -Encoding ascii
    if ($IsLinux -or $IsMacOS) {
        Invoke-ClusterTool chmod 600 $env:KUBECONFIG
    }
    if ((Invoke-ClusterTool kubectl config current-context) -ne "k3d-$Cluster") {
        throw 'Unexpected cluster context. No manifests were applied.'
    }
    if ($Action -eq 'Up') { Install-EventFlow }
    if ($Action -ne 'Status') { Wait-EventFlowRollout }
    if ($Action -eq 'Test') {
        & (Join-Path $PSScriptRoot 'smoke.ps1')
    } elseif ($Action -eq 'CheckScaling') {
        & (Join-Path $PSScriptRoot 'check-scaling.ps1')
    } else {
        Invoke-EventFlowKubectl get 'pods,hpa'
        Write-Host "Open http://127.0.0.1:8080/  |  Cluster: $Cluster"
    }
} finally {
    $env:PATH = $previousPath
    $env:KUBECONFIG = $previousConfig
}
