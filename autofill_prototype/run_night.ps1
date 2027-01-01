$ErrorActionPreference = "Stop"
Set-Location -LiteralPath $PSScriptRoot
try {
    & "$env:USERPROFILE\autofill-runtime\venv\Scripts\python.exe" night.py
} catch {
    Write-Error $_
    exit 1   # the interpreter could not be started
}
exit $LASTEXITCODE
