<#
.SYNOPSIS
Build one Python domain as a Nuitka standalone directory.

The domain repository is the source of truth. A temporary
`<build>/repo/domains/<domain>` tree is created so the existing
`domains.<domain>` import namespace used by the runtime stays unchanged.

Output:
  scheduler -> atelier-scheduler/
  pipelines -> atelier-pipelines-host/
  engines   -> atelier-engines-host/
#>
param(
    [Parameter(Mandatory = $true)]
    [string]$OutDir,

    [Parameter(Mandatory = $true)]
    [ValidateSet('scheduler', 'pipelines', 'engines')]
    [string]$Domain,

    [string]$RepoRoot = '',
    [string]$Python = '',
    [switch]$KeepBuild
)

$ErrorActionPreference = 'Stop'
$OutDir = [System.IO.Path]::GetFullPath($OutDir)
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
if (-not $RepoRoot) {
    $RepoRoot = (Resolve-Path (Join-Path $scriptDir '..')).Path
}
if (-not $Python) {
    $Python = Join-Path $RepoRoot '.venv\Scripts\python.exe'
}
if (-not (Test-Path $Python)) {
    throw "Python not found: $Python"
}

New-Item -ItemType Directory -Path $OutDir -Force | Out-Null
$build = Join-Path $OutDir ".$Domain-build"
Remove-Item $build -Recurse -Force -ErrorAction SilentlyContinue
$srcRoot = Join-Path $build 'repo'
$domainDst = Join-Path $srcRoot "domains\$Domain"
New-Item -ItemType Directory -Path $domainDst -Force | Out-Null

# Copy only source needed for the domain host build. Keep the original
# domains.<domain> import namespace by staging under repo/domains/<domain>.
$exclude = @('.git', '.github', '.venv', 'packaging', 'tests', '__pycache__', '.pytest_cache', '.mypy_cache', 'node_modules', 'dist', 'tmp', '.atelier-c4-native')
Get-ChildItem $RepoRoot -Force | Where-Object { $_.Name -notin $exclude } | ForEach-Object {
    if ($Domain -eq 'pipelines' -and $_.Name -eq 'definitions') { return }
    if ($Domain -eq 'engines' -and $_.Name -eq 'media') {
        $mediaDst = Join-Path $domainDst 'media'
        New-Item -ItemType Directory -Path $mediaDst -Force | Out-Null
        Get-ChildItem $_.FullName -Force | Where-Object { $_.Name -ne 'indextts' } | ForEach-Object {
            Copy-Item $_.FullName (Join-Path $mediaDst $_.Name) -Recurse -Force
        }
        return
    }
    Copy-Item $_.FullName (Join-Path $domainDst $_.Name) -Recurse -Force
}

$spec = switch ($Domain) {
    'scheduler' {
        @{
            Filename = 'atelier-scheduler.exe'
            Entry = "import asyncio`nimport os`nimport sys`n_root = os.environ.get('ATELIER_ROOT', '').strip()`nif _root:`n    sys.path.insert(0, os.path.join(_root, 'runtime-site-packages'))`nfrom domains.scheduler.domain import main`n`nif __name__ == '__main__':`n    asyncio.run(main())`n"
            Include = @('--include-package=domains.scheduler', '--include-package=atelier_sdk')
        }
    }
    'pipelines' {
        @{
            Filename = 'atelier-pipelines-host.exe'
            Entry = "import asyncio`nimport os`nimport sys`n_root = os.environ.get('ATELIER_ROOT', '').strip()`nif _root:`n    sys.path.insert(0, os.path.join(_root, 'runtime-site-packages'))`nfrom domains.pipelines.domain import main`n`nif __name__ == '__main__':`n    asyncio.run(main())`n"
            Include = @(
                '--include-package=domains.pipelines',
                '--include-package=atelier_sdk',
                '--nofollow-import-to=domains.pipelines.definitions',
                '--include-module=pydoc',
                '--include-module=aifc',
                '--include-module=audioop',
                '--include-module=chunk',
                '--include-module=sunau',
                '--include-module=wave'
            )
        }
    }
    'engines' {
        @{
            Filename = 'atelier-engines-host.exe'
            Entry = "import asyncio`nimport os`nimport sys`n_root = os.environ.get('ATELIER_ROOT', '').strip()`nif _root:`n    sys.path.insert(0, os.path.join(_root, 'runtime-site-packages'))`nfrom domains.engines.control.domain import main`n`nif __name__ == '__main__':`n    asyncio.run(main())`n"
            Include = @(
                '--include-package=domains.engines.control',
                '--include-package=domains.engines.base',
                '--include-package=domains.engines.execution',
                '--include-package=domains.engines.environments',
                '--include-package=domains.engines.config',
                '--include-package=atelier_sdk',
                '--nofollow-import-to=numpy',
                '--nofollow-import-to=PIL',
                '--nofollow-import-to=scipy',
                '--nofollow-import-to=librosa',
                '--nofollow-import-to=numba',
                '--nofollow-import-to=llvmlite',
                '--include-package=zoneinfo',
                '--include-module=_zoneinfo',
                '--include-package=tzdata',
                '--no-deployment-flag=excluded-module-usage',
                '--include-module=pydoc'
            )
        }
    }
}

$entry = Join-Path $build "entry_$Domain.py"
[System.IO.File]::WriteAllText($entry, $spec.Entry, (New-Object System.Text.UTF8Encoding($false)))
$script:NoFollowMore = @(
    '--nofollow-import-to=yt_dlp',
    '--nofollow-import-to=sklearn',
    '--nofollow-import-to=ruptures',
    '--nofollow-import-to=pooch',
    '--nofollow-import-to=joblib',
    '--nofollow-import-to=threadpoolctl',
    '--nofollow-import-to=lazy_loader',
    '--nofollow-import-to=soundfile',
    '--nofollow-import-to=soxr',
    '--nofollow-import-to=audioread',
    '--nofollow-import-to=requests',
    '--nofollow-import-to=urllib3',
    '--nofollow-import-to=certifi',
    '--nofollow-import-to=charset_normalizer',
    '--nofollow-import-to=idna',
    '--nofollow-import-to=pydantic',
    '--nofollow-import-to=pydantic_core',
    '--nofollow-import-to=uvicorn',
    '--nofollow-import-to=websockets',
    '--nofollow-import-to=h11',
    '--nofollow-import-to=msgpack',
    '--nofollow-import-to=narwhals',
    '--nofollow-import-to=cloudpickle',
    '--nofollow-import-to=decorator',
    '--nofollow-import-to=cffi',
    '--nofollow-import-to=pycparser',
    '--nofollow-import-to=platformdirs',
    '--nofollow-import-to=python_dotenv',
    '--nofollow-import-to=typing_extensions',
    '--nofollow-import-to=typing_inspection',
    '--nofollow-import-to=annotated_types',
    '--nofollow-import-to=click'
)

$nuitkaArgs = @(
    '-m', 'nuitka',
    '--standalone',
    "--jobs=$([Environment]::ProcessorCount)",
    '--assume-yes-for-downloads',
    "--output-dir=$OutDir",
    "--output-filename=$($spec.Filename)",
    '--windows-console-mode=force',
    '--no-deployment-flag=excluded-module-usage',
    '--include-module=ctypes.util',
    '--include-module=ctypes.wintypes',
    '--include-package=multiprocessing',
    '--include-module=_ctypes',
    '--remove-output'
) + $spec.Include + $script:NoFollowMore + @($entry)

Push-Location $srcRoot
try {
    & $Python @nuitkaArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Nuitka failed for $Domain"
    }
}
finally {
    Pop-Location
    if (-not $KeepBuild) {
        Remove-Item $build -Recurse -Force -ErrorAction SilentlyContinue
    }
}

$dist = Get-ChildItem $OutDir -Directory -Filter 'entry_*.dist' |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
if (-not $dist) {
    throw "Nuitka standalone folder missing in $OutDir"
}
$outName = switch ($Domain) {
    'scheduler' { 'atelier-scheduler' }
    'pipelines' { 'atelier-pipelines-host' }
    'engines' { 'atelier-engines-host' }
}
$targetDir = Join-Path $OutDir $outName
Remove-Item $targetDir -Recurse -Force -ErrorAction SilentlyContinue
Move-Item $dist.FullName $targetDir
$result = Join-Path $targetDir $spec.Filename
if (-not (Test-Path $result)) {
    throw "Artifact missing: $result"
}
Get-Item $result | Select-Object FullName, Length, LastWriteTime
# refresh 173138
