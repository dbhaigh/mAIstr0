#Requires -Version 7.4
# Run on the model head of an isolated, already-paired Windows test cluster.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Worker,
    [Parameter(Mandatory)][string]$Adapter,
    [string]$Head = $env:COMPUTERNAME,
    [int]$DashboardPort = 7451,
    [ValidateRange(1,100)][int]$Runs = 7,
    [switch]$PairFirst,
    [switch]$InterruptLocalWorker
)
$ErrorActionPreference = 'Stop'
$base = "http://localhost:$DashboardPort/api"
$nic = [Net.NetworkInformation.NetworkInterface]::GetAllNetworkInterfaces() | Where-Object Name -eq $Adapter
if (@($nic).Count -ne 1 -or $Head -eq $Worker) { throw 'Specify one LAN adapter and two different nodes' }

function Control($path, $method = 'GET', $payload = $null) {
    $options = @{ Uri = "$base/$path"; Method = $method; NoProxy = $true; MaximumRedirection = 0
                  TimeoutSec = 900; Headers = @{ Accept = 'application/json, text/event-stream' } }
    if ($null -ne $payload) {
        $options.Body = ConvertTo-Json $payload -Depth 12 -Compress
        $options.ContentType = 'application/json'
    }
    Invoke-RestMethod @options
}

function MemorySample {
    $nodes = Control nodes
    foreach ($id in $Head,$Worker) {
        $node = @($nodes | Where-Object id -eq $id)
        if ($node.Count -ne 1 -or !$node[0].healthy) { throw "Missing or unhealthy node: $id" }
        if ($node[0].active_tasks -or $node[0].draining) { throw "Busy or draining node: $id" }
        [ordered]@{ node = $id; sampled = $node[0].telemetry_at; version = $node[0].version
            hostUsedPct = $node[0].hardware.memory_usage_percent
            gpuUsedPct = if ($node[0].hardware.gpu_stats_available) { $node[0].hardware.gpu_utilization_percent }
            gpuFreeMiB = $node[0].hardware.gpu_memory_free_mb
            localAvailableMiB = if ($id -eq $Head) { (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024 }
            devices = @($node[0].hardware.devices | Where-Object kind -ne cpu |
                Select-Object kind,name,free_memory_mb,memory_mb,unified_memory) }
    }
}

function CheckPlacement($group, [string[]]$pins) {
    if ($group.state -ne 'ready' -or (Compare-Object $pins $group.plan.nodes.node_id) -or
        $group.model.name -ne $model.name -or $group.members.Where({!$_.started}).Count -or
        $group.plan.nodes.Where({$_.tensor_split_layers -le 0}).Count) {
        throw 'Unexpected group state, model or placement'
    }
    $status = Control "nodes/$Head/engines/managed" | ForEach-Object { $_ } |
        Where-Object { $_.id -eq 'maistr0-auto-head' -and $_.state -eq 'ready' }
    $process = Get-Process -Id $status.pid
    if ($process.Name -ne 'llama-server' -or $process.StartTime -lt $created -or
        $process.Id -notin (Get-NetTCPConnection -State Listen -LocalAddress 127.0.0.1 -LocalPort 8080).OwningProcess) {
        throw 'The local completion endpoint is not the managed test head'
    }
    if ($pins.Count -eq 1) { return }
    # A ready head can silently drop an incompatible RPC server. Verify both hops.
    $remote = $group.members | Where-Object { $_.role -eq 'worker' -and $_.node_id -eq $Worker }
    $target = [uri]("tcp://" + ($remote.rpc_relay_endpoint -replace '^tcp://',''))
    $connections = Get-NetTCPConnection -State Established
    $relay = @($connections | Where-Object { $_.OwningProcess -eq $process.Parent.Id -and
        $_.RemoteAddress -eq $target.Host -and $_.RemotePort -eq $target.Port })
    $rpc = [regex]::Match($process.CommandLine, '--rpc ([0-9.:,]+)').Groups[1].Value.Split(',')
    $remoteIndex = if ($group.plan.nodes[0].node_id -eq $Worker) { 0 } else { 1 }
    if ($rpc.Count -ne 2 -or $rpc[1 - $remoteIndex] -ne '127.0.0.1:50052' -or
        $rpc[$remoteIndex] -eq '127.0.0.1:50052' -or $rpc[$remoteIndex] -notmatch '^127\.0\.0\.1:(\d+)$') {
        throw 'Unexpected head RPC arguments'
    }
    $remotePort = [int]$Matches[1]
    $sockets = @($connections | Where-Object { $_.OwningProcess -eq $process.Id -and
        $_.RemoteAddress -eq '127.0.0.1' -and $_.RemotePort -eq $remotePort })
    if (!$relay.Count -or !$sockets.Count -or $relay[0].LocalAddress -notin
        (Get-NetIPAddress -InterfaceAlias $Adapter).IPAddress) {
        throw 'No active remote RPC path on the selected adapter; check worker versions and relay connectivity'
    }
}

function Traffic($start) {
    $end = $nic.GetIPStatistics()
    $tx = $end.BytesSent - $start.BytesSent
    $rx = $end.BytesReceived - $start.BytesReceived
    if ($tx -lt 0 -or $rx -lt 0) { throw 'LAN counters reset during measurement' }
    [ordered]@{ sent = $tx; received = $rx }
}

function Inference {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $body = [Net.Http.StringContent]::new($workload, [Text.Encoding]::UTF8, 'application/json')
    $req = [Net.Http.HttpRequestMessage]::new([Net.Http.HttpMethod]::Post, 'http://127.0.0.1:8080/completion')
    $req.Content = $body
    $deadline = [Threading.CancellationTokenSource]::new([TimeSpan]::FromSeconds(120))
    $response = $reader = $first = $timings = $null
    try {
        $response = $client.Send($req, [Net.Http.HttpCompletionOption]::ResponseHeadersRead, $deadline.Token)
        $null = $response.EnsureSuccessStatusCode()
        $reader = [IO.StreamReader]::new($response.Content.ReadAsStream())
        while ($null -ne ($line = $reader.ReadLineAsync($deadline.Token).AsTask().GetAwaiter().GetResult())) {
            if (!$line.StartsWith('data:')) { continue }
            $event = ConvertFrom-Json $line.Substring(5)
            if ($event.error) { throw 'Inference failed in stream' }
            if (!$first -and $event.content) { $first = $timer.Elapsed.TotalMilliseconds }
            if ($event.stop) { $timings = $event.timings }
        }
        if (!$first -or $timings.predicted_n -ne 128 -or $timings.prompt_n -le 0 -or
            $timings.prompt_per_second -le 0 -or $timings.predicted_per_second -le 0) {
            throw 'Incomplete generation or missing server timings'
        }
        [ordered]@{ ttftMs = $first; totalMs = $timer.Elapsed.TotalMilliseconds
            promptTokens = $timings.prompt_n; outputTokens = $timings.predicted_n
            promptTps = $timings.prompt_per_second; decodeTps = $timings.predicted_per_second }
    } finally {
        if ($reader) { $reader.Dispose() }
        if ($response) { $response.Dispose() }
        $req.Dispose()
        $deadline.Dispose()
    }
}

function ExerciseLoss($group) {
    $member = @($group.members | Where-Object { $_.node_id -eq $Head -and $_.role -eq 'worker' -and $_.started })
    $status = @(Control "nodes/$Head/engines/managed" | ForEach-Object { $_ } |
        Where-Object { $_.id -eq 'maistr0-auto-rpc' -and $_.state -eq 'ready' })
    if ($member.Count -ne 1 -or $status.Count -ne 1 -or $member[0].engine_id -ne $status[0].id -or
        $status[0].pid -le 0) { throw 'Cannot establish local test worker ownership' }
    $child = Get-Process -Id $status[0].pid
    $parent = Get-NetTCPConnection -State Listen -LocalPort $DashboardPort
    if ($child.Name -ne 'ggml-rpc-server' -or $child.StartTime -lt $created -or
        $child.Parent.Id -notin $parent.OwningProcess -or $child.Parent.Name -ne 'maistr0' -or
        $child.Id -notin (Get-NetTCPConnection -State Listen -LocalPort 50052 -LocalAddress 127.0.0.1).OwningProcess) {
        throw 'Refusing to interrupt an unverified process'
    }
    $timer = [Diagnostics.Stopwatch]::StartNew()
    Stop-Process -Id $child.Id -ErrorAction Stop
    $states = [ordered]@{}
    do {
        Start-Sleep -Milliseconds 500
        $current = (Control shards).groups | Where-Object id -eq $group.id
        if (!$current) { throw 'Test group disappeared during recovery' }
        if (!$states.Contains($current.state)) { $states[$current.state] = $timer.Elapsed.TotalSeconds }
    } until ($current.state -eq 'failed' -or $timer.Elapsed.TotalSeconds -ge 45)
    $action = if ($current.state -eq 'failed') { 'start' } else { 'restart' }
    $rebuilt = Control "shards/$($group.id)/$action" POST
    $ready = $timer.Elapsed.TotalSeconds
    CheckPlacement $rebuilt @($Head,$Worker)
    $check = Inference
    $completed = $timer.Elapsed.TotalSeconds
    CheckPlacement $rebuilt @($Head,$Worker)
    [ordered]@{ observedSeconds = $states; action = $action; split = $rebuilt.plan.tensor_split; readySeconds = $ready
        firstCompletionSeconds = $completed; check = $check }
}

function MeasureGroup([string[]]$pins) {
    if ((Control shards).groups.Count) { throw 'Requires an isolated cluster without other groups' }
    foreach ($id in $pins) {
        $engines = Control "nodes/$id/engines/managed"
        foreach ($engine in $engines) {
            if ($engine.state -ne 'stopped' -and !($id -eq $Head -and $engine.id -eq 'maistr0-auto-head' -and
                $engine.state -eq 'failed' -and !$engine.pid)) { throw "Busy engine on $id" }
        }
        if ('maistr0-auto-rpc' -notin $engines.id) { throw "Missing managed RPC worker on $id" }
    }
    $before = MemorySample
    $created = Get-Date
    $start = $nic.GetIPStatistics()
    $timer = [Diagnostics.Stopwatch]::StartNew()
    try {
        $group = Control shards POST @{ mode = 'llamacpp-rpc'; model = $model; pinned_nodes = $pins
            head_node_id = $Head; head_engine_id = 'maistr0-auto-head' }
    } catch [Microsoft.PowerShell.Commands.HttpResponseException] {
        $traffic = Traffic $start
        Write-Warning "Creation failed after $($timer.Elapsed.TotalSeconds)s; adapter sent $($traffic.sent), received $($traffic.received) bytes. Inspect failed groups in the dashboard before retrying."
        throw
    }
    if (!$group.id) { throw 'Missing created group ID; check the dashboard' }
    try {
        $load = $timer.Elapsed.TotalSeconds
        $loading = Traffic $start
        CheckPlacement $group $pins
        $warmup = Inference
        $start = $nic.GetIPStatistics()
        $timer.Restart()
        $samples = @(foreach ($i in 1..$Runs) { Inference })
        $seconds = $timer.Elapsed.TotalSeconds
        $serving = Traffic $start
        CheckPlacement $group $pins
        $record = [ordered]@{ pins = $pins; split = $group.plan.tensor_split; readySeconds = $load
            loadBytes = $loading; servingBytes = $serving; seconds = $seconds; warmup = $warmup
            usefulTps = 128 * $Runs / $seconds; before = $before; loaded = MemorySample; samples = $samples }
        if ($InterruptLocalWorker -and $pins.Count -eq 2) { $record.recovery = ExerciseLoss $group }
        $record
    } finally {
        for ($attempt = 1; ; $attempt++) {
            try {
                $null = Control "shards/$($group.id)" DELETE
                break
            } catch [Microsoft.PowerShell.Commands.HttpResponseException] {
                if ($attempt -ge 5 -or $_.Exception.Response.StatusCode -ne 409 -or
                    $_.ErrorDetails.Message -notmatch 'operation is already in progress') { throw }
                Start-Sleep -Seconds 1
            }
        }
    }
}

$model = Control "nodes/$Head/engines/managed/maistr0-auto-head/profile?requested_context=4096"
$workload = ConvertTo-Json @{ prompt = ((1..100) -join ' '); stream = $true; temperature = 0
    n_predict = 128; ignore_eos = $true; cache_prompt = $false; seed = 17 } -Compress
$handler = [Net.Http.HttpClientHandler]::new()
$handler.UseProxy = $handler.AllowAutoRedirect = $false
$client = [Net.Http.HttpClient]::new($handler)
try {
    if ($PairFirst) { $pair = MeasureGroup @($Head,$Worker) }
    $single = MeasureGroup @($Head)
    if (!$PairFirst) { $pair = MeasureGroup @($Head,$Worker) }
    if (@(($single.samples + $pair.samples).promptTokens | Sort-Object -Unique).Count -ne 1) {
        throw 'Prompt token counts differ between runs'
    }
    [ordered]@{ model = $model; adapter = $Adapter; pairFirst = $PairFirst.IsPresent
        single = $single; pair = $pair } | ConvertTo-Json -Depth 12
} finally {
    $client.Dispose()
}
