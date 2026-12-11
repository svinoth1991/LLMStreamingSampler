# Builds target\llm-stream-sampler-1.1.0.jar with the JDK only (no Maven).
# Usage:  .\build.ps1 [-JMeterHome C:\path\to\apache-jmeter-5.6.3] [-Install]
#   -JMeterHome defaults to the JMETER_HOME environment variable.
#   -Install    copies the jar into <JMeterHome>\lib\ext
param(
    [string]$JMeterHome = $env:JMETER_HOME,
    [switch]$Install
)
$ErrorActionPreference = "Stop"
if (-not $JMeterHome) { throw "Give -JMeterHome <path to JMeter> or set JMETER_HOME" }
$JMeterHome = (Resolve-Path $JMeterHome).Path
$core = Join-Path $JMeterHome "lib\ext\ApacheJMeter_core.jar"
if (-not (Test-Path $core)) { throw "Not a JMeter installation (no lib\ext\ApacheJMeter_core.jar): $JMeterHome" }

$jar     = "llm-stream-sampler-1.1.0.jar"
$target  = Join-Path $PSScriptRoot "target"
$classes = Join-Path $target "classes"

if (Test-Path $target) { Remove-Item -Recurse -Force $target }
New-Item -ItemType Directory -Force $classes | Out-Null

$cp = @($core, (Join-Path $JMeterHome "lib\*")) -join ";"

$sources = Get-ChildItem -Recurse "$PSScriptRoot\src\main\java" -Filter *.java | ForEach-Object { $_.FullName }
& javac --release 11 -encoding UTF-8 -Xlint:all,-serial,-processing,-path -cp $cp -d $classes @sources
if ($LASTEXITCODE -ne 0) { throw "javac failed" }

Copy-Item -Recurse -Force "$PSScriptRoot\src\main\resources\*" $classes
Copy-Item -Force "$PSScriptRoot\LICENSE" (New-Item -ItemType Directory -Force (Join-Path $classes "META-INF"))
& jar --create --file (Join-Path $target $jar) -C $classes .
if ($LASTEXITCODE -ne 0) { throw "jar failed" }
Write-Host "Built $target\$jar"

if ($Install) {
    Copy-Item -Force (Join-Path $target $jar) (Join-Path $JMeterHome "lib\ext")
    Write-Host "Installed into $JMeterHome\lib\ext (restart JMeter)"
}
