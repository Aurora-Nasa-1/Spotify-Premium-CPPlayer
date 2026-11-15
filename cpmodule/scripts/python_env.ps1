# Resolve a real Python 3 interpreter for the packaging scripts.
#
# Windows ships a `python.exe` app-execution alias that only opens the Store.
# Get-Command finds it, so scripts must probe the candidate before using it.

function Resolve-CPPython {
    param([string]$Explicit = "")

    function Test-CPPython([string]$Candidate) {
        try {
            $output = & $Candidate -c "import sys; print(sys.version_info[0])" 2>$null
            return ($LASTEXITCODE -eq 0 -and (($output | Select-Object -First 1) -as [string]).Trim() -eq "3")
        } catch {
            return $false
        }
    }

    if ($Explicit) {
        if (-not (Test-Path -LiteralPath $Explicit -PathType Leaf)) {
            throw "Python not found: $Explicit"
        }
        $resolved = (Resolve-Path -LiteralPath $Explicit).Path
        if (-not (Test-CPPython $resolved)) {
            throw "Not a usable Python 3 interpreter: $resolved"
        }
        return $resolved
    }

    if ($env:CP_PYTHON -and (Test-CPPython $env:CP_PYTHON)) {
        return $env:CP_PYTHON
    }

    foreach ($name in @("python3", "python")) {
        foreach ($command in @(Get-Command $name -All -ErrorAction SilentlyContinue)) {
            $source = $command.Source
            if (-not $source -or $source -match '(?i)WindowsApps') {
                continue
            }
            if (Test-CPPython $source) {
                return $source
            }
        }
    }

    # Common standalone/conda installs that are not on PATH.
    $direct = @()
    if ($env:CONDA_PREFIX) { $direct += (Join-Path $env:CONDA_PREFIX "python.exe") }
    if ($env:USERPROFILE) {
        $direct += (Join-Path $env:USERPROFILE "miniconda3\python.exe")
        $direct += (Join-Path $env:USERPROFILE "anaconda3\python.exe")
    }
    foreach ($candidate in $direct) {
        if (Test-CPPython $candidate) {
            return $candidate
        }
    }

    $searchRoots = @()
    if ($env:LOCALAPPDATA) {
        $searchRoots += (Join-Path $env:LOCALAPPDATA "Programs\Python")
    }
    if ($env:ProgramFiles) {
        $searchRoots += $env:ProgramFiles
    }
    $searchRoots += "C:\"
    foreach ($root in $searchRoots) {
        if (-not (Test-Path -LiteralPath $root -PathType Container)) {
            continue
        }
        $patterns = if ($root -eq "C:\") { @("Python3*") } else { @("Python3*", "Python*") }
        foreach ($pattern in $patterns) {
            $installs = @(Get-ChildItem -LiteralPath $root -Directory -Filter $pattern -ErrorAction SilentlyContinue |
                Sort-Object Name -Descending)
            foreach ($install in $installs) {
                $candidate = Join-Path $install.FullName "python.exe"
                if (Test-CPPython $candidate) {
                    return $candidate
                }
            }
        }
    }

    # Codex's bundled runtime is the only Python on some Windows images.
    if ($env:ProgramFiles) {
        $windowsApps = Join-Path $env:ProgramFiles "WindowsApps"
        $packages = @(Get-ChildItem -LiteralPath $windowsApps -Directory -Filter "OpenAI.CodexPrimaryRuntime*" -ErrorAction SilentlyContinue |
            Sort-Object Name -Descending)
        foreach ($package in $packages) {
            $candidate = Join-Path $package.FullName "dependencies\python\python.exe"
            if (Test-CPPython $candidate) {
                return $candidate
            }
        }
    }

    # The Python launcher is not a Store alias and can select a concrete
    # interpreter even when `python.exe` is shadowed.
    $launcher = Get-Command py -ErrorAction SilentlyContinue
    if ($launcher) {
        try {
            $resolved = & $launcher.Source -3 -c "import sys; print(sys.executable)" 2>$null
            if ($LASTEXITCODE -eq 0 -and $resolved) {
                $exe = (($resolved | Select-Object -First 1) -as [string]).Trim()
                if (Test-CPPython $exe) {
                    return $exe
                }
            }
        } catch {
            # Fall through to the actionable error below.
        }
    }

    throw "Python 3 not found. Pass -Python <path> or set CP_PYTHON."
}
