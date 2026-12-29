param(
  [Parameter(Mandatory = $true)]
  [ValidateSet('Dev', 'Prod')]
  [string]$Environment
)

$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$installScript = Join-Path $repoRoot 'Install-All-Scripts.sql'
$sqlcmd = 'C:\Program Files\Microsoft SQL Server\Client SDK\ODBC\180\Tools\Binn\SQLCMD.EXE'

if (-not (Test-Path -LiteralPath $installScript)) {
  throw "Install script is missing: $installScript"
}

if (-not (Test-Path -LiteralPath $sqlcmd)) {
  $sqlcmdCommand = Get-Command sqlcmd -ErrorAction SilentlyContinue
  if ($null -eq $sqlcmdCommand) {
    throw "sqlcmd was not found at $sqlcmd and is not on PATH."
  }
  $sqlcmd = $sqlcmdCommand.Source
}

if ($Environment -eq 'Dev') {
  $nodes = @(
    'FDC2SQLC01DN01',
    'FDC2SQLC01DN02',
    'FDC2SQLC01DN03',
    'FDC2SQLC02DN01',
    'FDC2SQLC02DN02',
    'FDC2SQLC02DN03'
  )
}
elseif ($Environment -eq 'Prod') {
  $nodes = @(
    'FDC1SQLC01N01',
    'FDC1SQLC01N02',
    'FDC2SQLC01N03',
    'FDC1SQLC02N01',
    'FDC1SQLC02N02',
    'FDC2SQLC02N03',
    'FDC1SQLC03SQL',
    'FDC2SQLC03N03',
    'FDC1-SQL-NDX01',
    'FDC1SQL01'
  )
}
else {
  throw "Unknown environment: $Environment"
}

$verifySql = @"
SET NOCOUNT ON;

DECLARE @Missing nvarchar(max) = N'';

IF OBJECT_ID(N'dbo.sp_ineachdb', N'P') IS NULL SET @Missing += N'sp_ineachdb, ';
IF OBJECT_ID(N'dbo.sp_Blitz', N'P') IS NULL SET @Missing += N'sp_Blitz, ';
IF OBJECT_ID(N'dbo.sp_BlitzAnalysis', N'P') IS NULL SET @Missing += N'sp_BlitzAnalysis, ';
IF OBJECT_ID(N'dbo.sp_BlitzBackups', N'P') IS NULL SET @Missing += N'sp_BlitzBackups, ';
IF OBJECT_ID(N'dbo.sp_BlitzCache', N'P') IS NULL SET @Missing += N'sp_BlitzCache, ';
IF OBJECT_ID(N'dbo.sp_BlitzFirst', N'P') IS NULL SET @Missing += N'sp_BlitzFirst, ';
IF OBJECT_ID(N'dbo.sp_BlitzIndex', N'P') IS NULL SET @Missing += N'sp_BlitzIndex, ';
IF OBJECT_ID(N'dbo.sp_BlitzLock', N'P') IS NULL SET @Missing += N'sp_BlitzLock, ';
IF OBJECT_ID(N'dbo.sp_BlitzWho', N'P') IS NULL SET @Missing += N'sp_BlitzWho, ';
IF OBJECT_ID(N'dbo.sp_DatabaseRestore', N'P') IS NULL SET @Missing += N'sp_DatabaseRestore, ';
IF OBJECT_ID(N'dbo.sp_kill', N'P') IS NULL SET @Missing += N'sp_kill, ';

IF @Missing <> N''
BEGIN
    SET @Missing = LEFT(@Missing, LEN(@Missing) - 1);
    THROW 50000, @Missing, 1;
END;

DECLARE @Version varchar(30), @VersionDate datetime;
EXEC dbo.sp_Blitz
    @VersionCheckMode = 1,
    @Version = @Version OUTPUT,
    @VersionDate = @VersionDate OUTPUT;

IF @Version IS NULL OR @VersionDate IS NULL
    THROW 50000, 'sp_Blitz version check failed.', 1;

SELECT
    @@SERVERNAME AS ServerName,
    @Version AS BlitzVersion,
    CONVERT(varchar(8), @VersionDate, 112) AS BlitzVersionDate;
"@

Write-Host "Deploying First Responder Kit to $Environment"
Write-Host "Install script: $installScript"
Write-Host "sqlcmd: $sqlcmd"

$failed = @()

foreach ($node in $nodes) {
  Write-Host ""
  Write-Host "=== $node ==="

  try {
    & $sqlcmd -S $node -d master -E -C -b -x -i $installScript
    if ($LASTEXITCODE -ne 0) {
      throw "Install-All-Scripts.sql failed on $node with exit code $LASTEXITCODE."
    }

    & $sqlcmd -S $node -d master -E -C -b -Q $verifySql
    if ($LASTEXITCODE -ne 0) {
      throw "First Responder Kit verification failed on $node with exit code $LASTEXITCODE."
    }

    Write-Host "Installed and verified on $node"
  }
  catch {
    Write-Host $_
    $failed += $node
  }
}

if ($failed.Count -gt 0) {
  throw "First Responder Kit deploy failed on: $($failed -join ', ')"
}

Write-Host ""
Write-Host "First Responder Kit deploy completed on all $Environment nodes."
