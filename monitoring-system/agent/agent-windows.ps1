#Requires -Version 5.1
<#
.SYNOPSIS
    Collection Agent - Windows (PowerShell)
    
.DESCRIPTION
    Collects system metrics and sends to HTTP Listener.
    Supports: CPU, Memory, Disk, Network
    
.PARAMETER Url
    HTTP Listener URL (default: http://localhost:3000)
    
.PARAMETER Interval
    Collection interval in seconds (default: 5)
    
.PARAMETER Hostname
    Override hostname
    
.PARAMETER Category
    Metric category (default: system)
    
.PARAMETER Verbose
    Verbose output

.EXAMPLE
    .\agent-windows.ps1 -Url http://localhost:3000 -Interval 5
#>

param(
    [string]$Url = "http://localhost:3000",
    [double]$Interval = 5,
    [string]$Hostname = $null,
    [string]$Category = "system",
    [switch]$Verbose = $false,
    [int]$MaxRetries = 3
)

# =============================================================================
# CONFIGURATION
# =============================================================================

$ErrorActionPreference = "Continue"
$ProgressPreference = "SilentlyContinue"

if ([string]::IsNullOrEmpty($Hostname)) {
    $Hostname = $env:COMPUTERNAME
}

$RetryBaseMs = 100
$RetryMaxMs = 5000
$Timeout = 10

# =============================================================================
# LOGGING
# =============================================================================

function Write-Log {
    param([string]$Message, [string]$Level = "INFO")
    $timestamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ss"
    if ($Verbose -or $Level -eq "ERROR") {
        Write-Host "[$timestamp] $Level`: $Message"
    }
}

# =============================================================================
# METRIC COLLECTION
# =============================================================================

function Get-CpuUsage {
    <# Get CPU usage percentage (0-1 scale) #>
    try {
        $cpu = Get-WmiObject Win32_Processor -ErrorAction Stop
        $usage = ($cpu | Measure-Object -Property LoadPercentage -Average).Average
        return [Math]::Round($usage / 100.0, 4)
    }
    catch {
        # Fallback using Get-Counter
        try {
            $counter = Get-Counter '\Processor(_Total)\% Processor Time' -SampleInterval 1 -MaxSamples 1
            return [Math]::Round($counter.CounterSamples.CookedValue / 100.0, 4)
        }
        catch {
            return 0.0
        }
    }
}

function Get-MemoryUsage {
    <# Get memory usage percentage (0-1 scale) #>
    try {
        $os = Get-WmiObject Win32_OperatingSystem -ErrorAction Stop
        $total = $os.TotalVisibleMemorySize
        $free = $os.FreePhysicalMemory
        $used = $total - $free
        return [Math]::Round($used / $total, 4)
    }
    catch {
        try {
            $cs = Get-WmiObject Win32_ComputerSystem -ErrorAction Stop
            $os = Get-WmiObject Win32_OperatingSystem -ErrorAction Stop
            $total = $cs.TotalPhysicalMemory
            $free = $os.FreePhysicalMemory * 1KB
            return [Math]::Round(($total - $free) / $total, 4)
        }
        catch {
            return 0.0
        }
    }
}

function Get-DiskUsage {
    <# Get disk usage percentage for C: drive (0-1 scale) #>
    try {
        $disk = Get-WmiObject Win32_LogicalDisk -Filter "DeviceID='C:'" -ErrorAction Stop
        return [Math]::Round($disk.Size / $disk.Size * $disk.FreeSpace / $disk.Size, 4)
    }
    catch {
        try {
            $disk = Get-PSDrive C -ErrorAction Stop
            $used = $disk.Used
            $total = $used + $disk.Free
            return [Math]::Round($used / $total, 4)
        }
        catch {
            return 0.0
        }
    }
}

function Get-NetworkStats {
    <# Get network I/O rates #>
    $stats = @{
        rx_bytes_sec = 0.0
        tx_bytes_sec = 0.0
    }
    
    try {
        $netAdapters = Get-WmiObject Win32_PerfRawData_Tcpip_NetworkInterface -ErrorAction Stop
        
        $totalRx = 0
        $totalTx = 0
        
        foreach ($adapter in $netAdapters) {
            $totalRx += $adapter.BytesReceivedPersec
            $totalTx += $adapter.BytesSentPersec
        }
        
        # Get previous values from temp file
        $tempFile = "$env:TEMP\agent_network_prev.json"
        $now = [int](Get-Date -UFormat %s)
        
        if (Test-Path $tempFile) {
            $prev = Get-Content $tempFile | ConvertFrom-Json
            $timeDiff = $now - $prev.time
            
            if ($timeDiff -gt 0) {
                $stats.rx_bytes_sec = [Math]::Round(($totalRx - $prev.rx) / $timeDiff, 2)
                $stats.tx_bytes_sec = [Math]::Round(($totalTx - $prev.tx) / $timeDiff, 2)
            }
        }
        
        # Save current values
        @{
            time = $now
            rx = $totalRx
            tx = $totalTx
        } | ConvertTo-Json | Set-Content $tempFile
    }
    catch {
        # Ignore errors
    }
    
    return $stats
}

function Get-ProcessCount {
    <# Get number of running processes #>
    try {
        return @(Get-Process -ErrorAction SilentlyContinue).Count
    }
    catch {
        return 0
    }
}

function Get-UptimeSeconds {
    <# Get system uptime in seconds #>
    try {
        $os = Get-WmiObject Win32_OperatingSystem -ErrorAction Stop
        $lastBoot = $os.ConvertToDateTime($os.LastBootUpTime)
        return [int]((Get-Date) - $lastBoot).TotalSeconds
    }
    catch {
        return 0
    }
}

function Get-AllMetrics {
    <# Collect all metrics #>
    $metrics = @{
        cpu = Get-CpuUsage
        memory = Get-MemoryUsage
        disk = Get-DiskUsage
        process_count = [float](Get-ProcessCount)
        uptime_seconds = [float](Get-UptimeSeconds)
    }
    
    # Add network stats
    $netStats = Get-NetworkStats
    $metrics.network_rx_bytes_sec = $netStats.rx_bytes_sec
    $metrics.network_tx_bytes_sec = $netStats.tx_bytes_sec
    
    return $metrics
}

# =============================================================================
# HTTP SEND
# =============================================================================

function Send-Metrics {
    param([hashtable]$Payload)
    
    $url = "$Url/ingest/metrics"
    $attempt = 1
    $delay = $RetryBaseMs
    
    while ($attempt -le $MaxRetries) {
        Write-Log "Sending metrics (attempt $attempt/$MaxRetries)..."
        
        try {
            $json = $Payload | ConvertTo-Json -Depth 10 -Compress
            
            $response = Invoke-RestMethod `
                -Uri $url `
                -Method Post `
                -ContentType "application/json" `
                -Body $json `
                -TimeoutSec $Timeout `
                -ErrorAction Stop
            
            Write-Log "Success: HTTP 200"
            return $true
        }
        catch {
            $statusCode = 0
            if ($_.Exception.Response) {
                $statusCode = [int]$_.Exception.Response.StatusCode
            }
            
            switch ($statusCode) {
                {$_ -in 200..299} {
                    Write-Log "Success: HTTP $statusCode"
                    return $true
                }
                {$_ -eq 429} {
                    Write-Log "Rate limited (429), waiting..."
                    Start-Sleep -Milliseconds $delay
                }
                {$_ -in 400..499} {
                    Write-Log "Client error: HTTP $statusCode - not retrying"
                    return $false
                }
                {$_ -in 500..599} {
                    Write-Log "Server error: HTTP $statusCode - retrying..."
                    Start-Sleep -Milliseconds $delay
                }
                default {
                    Write-Log "Connection error: $($_.Exception.Message)"
                    Start-Sleep -Milliseconds $delay
                }
            }
        }
        
        $delay = [Math]::Min($delay * 2, $RetryMaxMs)
        $attempt++
    }
    
    Write-Log "Failed after $MaxRetries attempts" -Level "ERROR"
    return $false
}

# =============================================================================
# SIGNAL HANDLING
# =============================================================================

$shutdown = $false

$null = Register-EngineEvent -SourceIdentifier PowerShell.Exiting -Action {
    $script:shutdown = $true
}

# Ctrl+C handler
[Console]::TreatControlCAsInput = $false
$null = Register-ObjectEvent -InputObject ([Console]) -EventName CancelKeyPress -Action {
    $script:shutdown = $true
    Write-Host "`nShutdown requested..."
}

# =============================================================================
# MAIN LOOP
# =============================================================================

Write-Log "Starting Windows Collection Agent"
Write-Log "HTTP URL: $Url"
Write-Log "Interval: ${Interval}s"
Write-Log "Hostname: $Hostname"
Write-Log "Category: $Category"

$consecutiveFailures = 0
$maxConsecutiveFailures = 10

while (-not $shutdown) {
    try {
        # Collect metrics
        $metrics = Get-AllMetrics
        Write-Log "Collected metrics: cpu=$($metrics.cpu), memory=$($metrics.memory)"
        
        # Build payload
        $payload = @{
            hostname = $Hostname
            category = $Category
            timestamp = [int](Get-Date -UFormat %s)
            metrics = $metrics
            tags = @{
                os = "windows"
                agent = "powershell"
                powershell_version = $PSVersionTable.PSVersion.ToString()
                collection_interval = $Interval.ToString()
            }
        }
        
        # Send
        $success = Send-Metrics -Payload $payload
        
        if ($success) {
            $consecutiveFailures = 0
        }
        else {
            $consecutiveFailures++
            if ($consecutiveFailures -ge $maxConsecutiveFailures) {
                Write-Log "Too many consecutive failures, increasing interval" -Level "ERROR"
                Start-Sleep -Seconds ($Interval * 2)
                $consecutiveFailures = 0
            }
        }
    }
    catch {
        Write-Log "Error in collection loop: $($_.Exception.Message)" -Level "ERROR"
    }
    
    # Wait for next collection
    if (-not $shutdown) {
        Start-Sleep -Seconds $Interval
    }
}

Write-Log "Agent stopped"