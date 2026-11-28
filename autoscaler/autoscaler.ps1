# ============================================================================
# Atividade 02 - Airflow Distribuido
# Autoscaler dos workers Celery
#
# Estrategia:
#   - Observa TaskInstances queued + running no PostgreSQL do Airflow.
#   - Cada worker possui concurrency = 2.
#   - Cresce gradualmente ate no maximo 5 workers.
#   - Reduz somente quando nao existem tasks queued nem running.
#   - Espera 3 ciclos ociosos antes de cada scale-in.
#
# Limites:
#   minimo = 1 worker
#   maximo = 5 workers
# ============================================================================

$ErrorActionPreference = "Stop"

# ----------------------------------------------------------------------------
# Configuracao
# ----------------------------------------------------------------------------

$MinWorkers = 1
$MaxWorkers = 5
$ConcurrencyPerWorker = 2

$PollIntervalSeconds = 5
$IdleCyclesBeforeScaleIn = 3

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$WorkersDirectory = Join-Path $ProjectRoot "airflow-workers"
$ComposeFile = Join-Path $WorkersDirectory "docker-compose-workers-dynamic.yaml"

$IdleCycles = 0


# ----------------------------------------------------------------------------
# Log
# ----------------------------------------------------------------------------

function Write-AutoscalerLog {
    param(
        [string]$Message
    )

    $Timestamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"

    Write-Host "[$Timestamp] [AUTOSCALER] $Message"
}


# ----------------------------------------------------------------------------
# Fila Redis
#
# Mantemos esta medicao para observabilidade.
# O scale-out nao depende exclusivamente dela porque o teste mostrou que
# mensagens podem ser consumidas/reservadas pelo Celery enquanto as
# TaskInstances continuam ativas no Airflow.
# ----------------------------------------------------------------------------

function Get-RedisQueuedTasks {

    $Result = docker exec airflow-redis redis-cli LLEN default 2>$null

    if ($LASTEXITCODE -ne 0) {
        throw "Falha ao consultar Redis."
    }

    $Value = ($Result | Select-Object -Last 1).ToString().Trim()

    return [int]$Value
}


# ----------------------------------------------------------------------------
# Tasks queued e running no Airflow
# ----------------------------------------------------------------------------

function Get-AirflowTaskCounts {

    $Query = "SELECT COUNT(*) FILTER (WHERE state = 'queued'), COUNT(*) FILTER (WHERE state = 'running') FROM task_instance;"

    $Result = docker exec airflow-postgres psql `
        -U airflow `
        -d airflow `
        -t `
        -A `
        -F "|" `
        -c $Query `
        2>$null

    if ($LASTEXITCODE -ne 0) {
        throw "Falha ao consultar PostgreSQL."
    }

    $Line = ($Result | Select-Object -Last 1).ToString().Trim()

    $Parts = $Line.Split("|")

    if ($Parts.Count -ne 2) {
        throw "Resposta inesperada do PostgreSQL: $Line"
    }

    return @{
        Queued  = [int]$Parts[0]
        Running = [int]$Parts[1]
    }
}


# ----------------------------------------------------------------------------
# Quantidade atual de workers
# ----------------------------------------------------------------------------

function Get-CurrentWorkers {

    $Workers = @(
        docker ps `
            --filter "name=airflow-workers-airflow-worker" `
            --filter "status=running" `
            --format "{{.Names}}"
    )

    return [int]$Workers.Count
}


# ----------------------------------------------------------------------------
# Quantidade desejada
#
# Exemplo com concurrency = 2:
#
#   1-2 tasks  = 1 worker
#   3-4 tasks  = 2 workers
#   5-6 tasks  = 3 workers
#   7-8 tasks  = 4 workers
#   9+ tasks   = 5 workers
# ----------------------------------------------------------------------------

function Get-DesiredWorkers {
    param(
        [int]$ActiveTasks
    )

    if ($ActiveTasks -le 0) {
        return $MinWorkers
    }

    $Desired = [Math]::Ceiling(
        [double]$ActiveTasks / [double]$ConcurrencyPerWorker
    )

    $Desired = [int]$Desired

    if ($Desired -lt $MinWorkers) {
        $Desired = $MinWorkers
    }

    if ($Desired -gt $MaxWorkers) {
        $Desired = $MaxWorkers
    }

    return $Desired
}


# ----------------------------------------------------------------------------
# Altera escala
# ----------------------------------------------------------------------------

function Set-WorkerScale {
    param(
        [int]$Workers
    )

    if ($Workers -lt $MinWorkers) {
        $Workers = $MinWorkers
    }

    if ($Workers -gt $MaxWorkers) {
        $Workers = $MaxWorkers
    }

    Write-AutoscalerLog "Alterando capacidade para $Workers worker(s)."

    Push-Location $WorkersDirectory

    try {

        docker compose `
            -f $ComposeFile `
            up `
            -d `
            --no-recreate `
            --scale "airflow-worker=$Workers"

        if ($LASTEXITCODE -ne 0) {
            throw "docker compose falhou. Codigo: $LASTEXITCODE"
        }

    }
    finally {
        Pop-Location
    }
}


# ----------------------------------------------------------------------------
# Cabecalho
# ----------------------------------------------------------------------------

Write-Host ""
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host " AIRFLOW CELERY WORKER AUTOSCALER" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

Write-AutoscalerLog "Minimo             : $MinWorkers"
Write-AutoscalerLog "Maximo             : $MaxWorkers"
Write-AutoscalerLog "Concurrency/worker : $ConcurrencyPerWorker"
Write-AutoscalerLog "Intervalo          : $PollIntervalSeconds segundo(s)"
Write-AutoscalerLog "Scale-in apos      : $IdleCyclesBeforeScaleIn ciclos"

Write-Host ""


# ----------------------------------------------------------------------------
# Loop
# ----------------------------------------------------------------------------

while ($true) {

    try {

        $RedisQueued = Get-RedisQueuedTasks
        $TaskCounts = Get-AirflowTaskCounts

        $QueuedTasks = [int]$TaskCounts.Queued
        $RunningTasks = [int]$TaskCounts.Running

        $ActiveTasks = $QueuedTasks + $RunningTasks

        $CurrentWorkers = Get-CurrentWorkers
        $DesiredWorkers = Get-DesiredWorkers -ActiveTasks $ActiveTasks


        Write-AutoscalerLog (
            "redis_queue=$RedisQueued | " +
            "airflow_queued=$QueuedTasks | " +
            "airflow_running=$RunningTasks | " +
            "active=$ActiveTasks | " +
            "workers=$CurrentWorkers | " +
            "desired=$DesiredWorkers"
        )


        # --------------------------------------------------------------------
        # Nunca permitir menos que o minimo
        # --------------------------------------------------------------------

        if ($CurrentWorkers -lt $MinWorkers) {

            Write-AutoscalerLog "SCALE OUT: $CurrentWorkers -> $MinWorkers"

            Set-WorkerScale -Workers $MinWorkers

            $IdleCycles = 0

            Start-Sleep -Seconds $PollIntervalSeconds
            continue
        }


        # --------------------------------------------------------------------
        # SCALE OUT
        #
        # Crescimento gradual: no um worker por ciclo.
        # --------------------------------------------------------------------

        if ($DesiredWorkers -gt $CurrentWorkers) {

            $TargetWorkers = $CurrentWorkers + 1

            if ($TargetWorkers -gt $DesiredWorkers) {
                $TargetWorkers = $DesiredWorkers
            }

            if ($TargetWorkers -gt $MaxWorkers) {
                $TargetWorkers = $MaxWorkers
            }

            Write-AutoscalerLog (
                "Demanda acima da capacidade. " +
                "SCALE OUT: $CurrentWorkers -> $TargetWorkers"
            )

            Set-WorkerScale -Workers $TargetWorkers

            $IdleCycles = 0

            Start-Sleep -Seconds $PollIntervalSeconds
            continue
        }


        # --------------------------------------------------------------------
        # Ainda existe trabalho.
        #
        # Mesmo que desired seja menor que current, nao fazemos scale-in
        # enquanto existir QUALQUER task queued/running.
        # --------------------------------------------------------------------

        if ($ActiveTasks -gt 0) {

            Write-AutoscalerLog (
                "Existem $ActiveTasks task(s) ativa(s). " +
                "Capacidade mantida."
            )

            $IdleCycles = 0

            Start-Sleep -Seconds $PollIntervalSeconds
            continue
        }


        # --------------------------------------------------------------------
        # SCALE IN
        #
        # So chegamos aqui com:
        #
        # queued  = 0
        # running = 0
        # --------------------------------------------------------------------

        if ($CurrentWorkers -gt $MinWorkers) {

            $IdleCycles = $IdleCycles + 1

            Write-AutoscalerLog (
                "Ambiente ocioso. Ciclo $IdleCycles de " +
                "$IdleCyclesBeforeScaleIn."
            )


            if ($IdleCycles -ge $IdleCyclesBeforeScaleIn) {

                # Nova consulta imediatamente antes de remover capacidade.
                $FinalCounts = Get-AirflowTaskCounts

                $FinalQueued = [int]$FinalCounts.Queued
                $FinalRunning = [int]$FinalCounts.Running

                Write-AutoscalerLog (
                    "Verificacao final: queued=$FinalQueued | " +
                    "running=$FinalRunning"
                )


                if (($FinalQueued -eq 0) -and ($FinalRunning -eq 0)) {

                    $TargetWorkers = $CurrentWorkers - 1

                    if ($TargetWorkers -lt $MinWorkers) {
                        $TargetWorkers = $MinWorkers
                    }

                    Write-AutoscalerLog (
                        "Scale-in seguro autorizado. " +
                        "SCALE IN: $CurrentWorkers -> $TargetWorkers"
                    )

                    Set-WorkerScale -Workers $TargetWorkers

                }
                else {

                    Write-AutoscalerLog (
                        "Nova atividade detectada. Scale-in cancelado."
                    )
                }

                $IdleCycles = 0
            }

        }
        else {

            $IdleCycles = 0

            Write-AutoscalerLog (
                "Ambiente ocioso e capacidade ja esta no minimo."
            )
        }

    }
    catch {

        Write-AutoscalerLog "ERRO: $($_.Exception.Message)"
    }


    Start-Sleep -Seconds $PollIntervalSeconds
}