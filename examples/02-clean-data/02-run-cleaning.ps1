#requires -Version 5.1
<#
.SYNOPSIS
Minimal mko_data_cleaner runner driven by neighboring INI file(s).

.DESCRIPTION
Reads one INI config (or multiple 02-run-cleaning*.ini in the script folder),
validates required settings and paths, builds a temporary mko_data_cleaner
settings directory from INI values (unless [run] settings_dir is set), and runs
"python -m mko_data_cleaner.app run" with explicit CLI options.

The INI file is never modified. Temporary generated settings are removed after
each run unless keep_temp_settings=true.
#>
[CmdletBinding()]
param(
    [string]$ConfigPath = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Write-Step([string]$Message) {
    Write-Host ''
    Write-Host '============================================================'
    Write-Host $Message
    Write-Host '============================================================'
}
function Write-Info([string]$Message) { Write-Host "[INFO] $Message" }
function Write-Ok([string]$Message)   { Write-Host "[OK]   $Message" }
function Write-Fail([string]$Message) { Write-Host "[FAIL] $Message" }

function Wait-ScriptClose {
    # Keep the console window open so the user can read errors when the script
    # is launched by double-click / Explorer. In non-interactive hosts Read-Host
    # throws and is ignored.
    try {
        Write-Host ''
        [void](Read-Host 'Press Enter to close')
    } catch {
        # Non-interactive host: ignore.
    }
}

function Get-TrimmedOrEmpty([object]$Value) {
    if ($null -eq $Value) { return '' }
    return ([string]$Value).Trim()
}

function Parse-BoolValue([string]$Text, [string]$KeyName) {
    $v = Get-TrimmedOrEmpty $Text
    switch ($v.ToLowerInvariant()) {
        'true'  { return $true }
        'false' { return $false }
        '1'     { return $true }
        '0'     { return $false }
        'yes'   { return $true }
        'no'    { return $false }
        'y'     { return $true }
        'n'     { return $false }
        default { throw "Invalid boolean value for '$KeyName': '$Text'. Use true/false." }
    }
}

function Parse-IntValue([string]$Text, [string]$KeyName) {
    $v = Get-TrimmedOrEmpty $Text
    $n = 0
    if (-not [int]::TryParse($v, [ref]$n)) {
        throw "Invalid integer value for '$KeyName': '$Text'."
    }
    return $n
}

function Read-IniFile([string]$Path) {
    $result = @{}
    $section = '_root'
    $result[$section] = @{}
    $lineNo = 0
    foreach ($rawLine in Get-Content -LiteralPath $Path -Encoding UTF8) {
        $lineNo++
        $line = $rawLine
        if ($null -eq $line) { continue }
        $trimmed = $line.Trim()
        if ($trimmed.Length -eq 0) { continue }
        if ($trimmed.StartsWith(';') -or $trimmed.StartsWith('#')) { continue }

        if ($trimmed.StartsWith('[') -and $trimmed.EndsWith(']')) {
            $section = $trimmed.Substring(1, $trimmed.Length - 2).Trim()
            if ([string]::IsNullOrWhiteSpace($section)) {
                throw "Invalid empty section name at line $lineNo in '$Path'."
            }
            if (-not $result.ContainsKey($section)) { $result[$section] = @{} }
            continue
        }

        $eq = $line.IndexOf('=')
        if ($eq -lt 0) {
            throw "Invalid line $lineNo in '$Path': expected key = value."
        }
        $key = $line.Substring(0, $eq).Trim()
        $value = $line.Substring($eq + 1)
        # Trim surrounding spaces; keep intentional inner content.
        $value = $value.Trim()
        # Remove optional surrounding quotes.
        if ($value.Length -ge 2) {
            $first = $value[0]
            $last = $value[$value.Length - 1]
            if (($first -eq '"' -and $last -eq '"') -or ($first -eq "'" -and $last -eq "'")) {
                $value = $value.Substring(1, $value.Length - 2)
            }
        }
        if ([string]::IsNullOrWhiteSpace($key)) {
            throw "Invalid empty key at line $lineNo in '$Path'."
        }
        if (-not $result.ContainsKey($section)) { $result[$section] = @{} }
        $result[$section][$key] = $value
    }
    return $result
}

function Get-IniValue([hashtable]$Ini, [string]$Section, [string]$Key, [string]$Default = $null) {
    if ($Ini.ContainsKey($Section)) {
        $sec = $Ini[$Section]
        if ($sec -is [hashtable] -and $sec.ContainsKey($Key)) {
            return [string]$sec[$Key]
        }
    }
    return $Default
}

function Test-IniHasKey([hashtable]$Ini, [string]$Section, [string]$Key) {
    if (-not $Ini.ContainsKey($Section)) { return $false }
    $sec = $Ini[$Section]
    return ($sec -is [hashtable] -and $sec.ContainsKey($Key))
}

function Resolve-PathFromBase([string]$BaseDir, [string]$PathText) {
    if ([string]::IsNullOrWhiteSpace($PathText)) { return $null }
    $expanded = [Environment]::ExpandEnvironmentVariables($PathText.Trim())
    if ([System.IO.Path]::IsPathRooted($expanded)) {
        return [System.IO.Path]::GetFullPath($expanded)
    }
    return [System.IO.Path]::GetFullPath((Join-Path $BaseDir $expanded))
}

function Get-CommandSource([string]$Name) {
    $cmd = Get-Command -Name $Name -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($null -eq $cmd) { return $null }
    if ($cmd.Source) { return [string]$cmd.Source }
    if ($cmd.Path) { return [string]$cmd.Path }
    return $null
}

function Resolve-PythonExecutable([string]$Requested, [string]$IniDir) {
    $candidates = @()
    if (-not [string]::IsNullOrWhiteSpace($Requested)) {
        $candidates += $Requested.Trim()
    } else {
        foreach ($name in @('py', 'python', 'python3')) {
            $candidates += $name
        }
    }

    foreach ($candidate in $candidates) {
        $looksLikePath = ($candidate -match '[\\/]') -or ($candidate -match '^[A-Za-z]:')
        if ($looksLikePath) {
            $resolved = Resolve-PathFromBase -BaseDir $IniDir -PathText $candidate
            if (-not (Test-Path -LiteralPath $resolved -PathType Leaf)) { continue }
            $probe = & $resolved -c "import sys; print(sys.executable)" 2>$null
            if ($LASTEXITCODE -eq 0 -and $probe) { return ([string]$probe).Trim() }
            continue
        }

        $source = Get-CommandSource -Name $candidate
        if (-not $source) { continue }
        if ($candidate -ieq 'py') {
            # Prefer a Python 3 launcher resolution when available.
            $probe = & $source -3 -c "import sys; print(sys.executable)" 2>$null
            if ($LASTEXITCODE -eq 0 -and $probe) { return ([string]$probe).Trim() }
            $probe = & $source -c "import sys; print(sys.executable)" 2>$null
            if ($LASTEXITCODE -eq 0 -and $probe) { return ([string]$probe).Trim() }
            continue
        }
        $probe = & $source -c "import sys; print(sys.executable)" 2>$null
        if ($LASTEXITCODE -eq 0 -and $probe) { return ([string]$probe).Trim() }
    }

    return $null
}

function Test-PythonHasMko([string]$PythonExe) {
    $prevErrorAction = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $out = & $PythonExe -c "import importlib.util, sys; sys.exit(0 if importlib.util.find_spec('mko_data_cleaner') else 1)" 2>&1
    $code = $LASTEXITCODE
    $ErrorActionPreference = $prevErrorAction
    return ($code -eq 0)
}

function Convert-ToJsonFile([object]$Object, [string]$Path) {
    $json = $Object | ConvertTo-Json -Depth 20
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($Path, $json + "`n", $utf8NoBom)
}

function New-TempSettingsBase([hashtable]$Ini) {
    $tempBase = Join-Path ([System.IO.Path]::GetTempPath()) ("mko_data_cleaner_min_" + [guid]::NewGuid().ToString('N'))
    $settingsDir = Join-Path $tempBase 'settings'
    New-Item -ItemType Directory -Path $settingsDir -Force | Out-Null

    # Defaults mirror src/mko_data_cleaner/settings/app_config.json5.
    $importFolder = Get-IniValue $Ini 'data_paths' 'import_folder' 'raw_data'
    $exportFolder = Get-IniValue $Ini 'data_paths' 'export_folder' 'clean_data'
    $dictFile = Get-IniValue $Ini 'data_paths' 'dict_file' 'dict/merged_dictionary.csv'
    $dbFile = Get-IniValue $Ini 'data_paths' 'db_file' 'data_base/db_example.db'

    $ext = Get-IniValue $Ini 'data_file_settings' 'extension' 'gz'
    $indexColumnRaw = Get-IniValue $Ini 'data_file_settings' 'index_column' 'AdId'
    $dateColumnRaw = Get-IniValue $Ini 'data_file_settings' 'date_column' 'researchDate'
    $indexColumn = if ([string]::IsNullOrWhiteSpace([string]$indexColumnRaw)) { $null } else { [string]$indexColumnRaw }
    $dateColumn = if ([string]::IsNullOrWhiteSpace([string]$dateColumnRaw)) { $null } else { [string]$dateColumnRaw }

    $dictExt = Get-IniValue $Ini 'dict_file_settings' 'extension' 'gz'
    $addSeparator = Get-IniValue $Ini 'dict_file_settings' 'add_separator' ', '
    $ftsSeparator = Get-IniValue $Ini 'dict_file_settings' 'fts_separator' '|'
    $colAction = Parse-IntValue (Get-IniValue $Ini 'dict_file_settings' 'col_action' '0') 'dict_file_settings.col_action'
    $colMatch = Parse-IntValue (Get-IniValue $Ini 'dict_file_settings' 'col_match' '1') 'dict_file_settings.col_match'
    $colSearch = Parse-IntValue (Get-IniValue $Ini 'dict_file_settings' 'col_search' '2') 'dict_file_settings.col_search'
    $colTerm = Parse-IntValue (Get-IniValue $Ini 'dict_file_settings' 'col_term' '4') 'dict_file_settings.col_term'

    $tableName = Get-IniValue $Ini 'database_settings' 'table_name' 'data_table'

    $readSeparator = Get-IniValue $Ini 'read_settings.from_csv' 'separator' ';'
    $readEncoding = Get-IniValue $Ini 'read_settings.from_csv' 'encoding' 'utf8'
    $readDecimalComma = Parse-BoolValue (Get-IniValue $Ini 'read_settings.from_csv' 'decimal_comma' 'true') 'read_settings.from_csv.decimal_comma'
    $readSkipRows = Parse-IntValue (Get-IniValue $Ini 'read_settings.from_csv' 'skip_rows' '0') 'read_settings.from_csv.skip_rows'
    $readHasHeader = Parse-BoolValue (Get-IniValue $Ini 'read_settings.from_csv' 'has_header' 'true') 'read_settings.from_csv.has_header'
    $readIgnoreErrors = Parse-BoolValue (Get-IniValue $Ini 'read_settings.from_csv' 'ignore_errors' 'false') 'read_settings.from_csv.ignore_errors'
    $readInferSchemaLength = Parse-BoolValue (Get-IniValue $Ini 'read_settings.from_csv' 'infer_schema_length' 'false') 'read_settings.from_csv.infer_schema_length'

    $exportChunkSize = Parse-IntValue (Get-IniValue $Ini 'export_settings.to_csv' 'chunk_size' '100000') 'export_settings.to_csv.chunk_size'
    $exportIncludeBom = Parse-BoolValue (Get-IniValue $Ini 'export_settings.to_csv' 'include_bom' 'true') 'export_settings.to_csv.include_bom'
    $exportSeparator = Get-IniValue $Ini 'export_settings.to_csv' 'separator' ';'
    $exportDecimalComma = Parse-BoolValue (Get-IniValue $Ini 'export_settings.to_csv' 'decimal_comma' 'true') 'export_settings.to_csv.decimal_comma'
    $exportIncludeHeader = Parse-BoolValue (Get-IniValue $Ini 'export_settings.to_csv' 'include_header' 'true') 'export_settings.to_csv.include_header'
    $exportCompressionRaw = Get-IniValue $Ini 'export_settings.to_csv' 'compression' 'gzip'
    $exportCompression = if ([string]::IsNullOrWhiteSpace($exportCompressionRaw) -or $exportCompressionRaw.Trim().ToLowerInvariant() -eq 'null' -or $exportCompressionRaw.Trim().ToLowerInvariant() -eq 'none') { $null } else { $exportCompressionRaw.Trim() }

    $clearExportFolder = Parse-BoolValue (Get-IniValue $Ini 'options' 'clear_export_folder' 'false') 'options.clear_export_folder'
    $force = Parse-BoolValue (Get-IniValue $Ini 'options' 'force' 'false') 'options.force'
    $deduplicate = Parse-BoolValue (Get-IniValue $Ini 'options' 'deduplicate' 'false') 'options.deduplicate'

    $allowedExt = @('csv', 'gz')
    if ($allowedExt -notcontains ([string]$ext).Trim().TrimStart('.').ToLowerInvariant()) {
        throw "Unsupported data_file_settings.extension '$ext'. Supported: csv, gz."
    }
    if ($allowedExt -notcontains ([string]$dictExt).Trim().TrimStart('.').ToLowerInvariant()) {
        throw "Unsupported dict_file_settings.extension '$dictExt'. Supported: csv, gz."
    }

    $appConfig = [ordered]@{
        data_paths = [ordered]@{
            import_folder = $importFolder
            export_folder = $exportFolder
            dict_file = $dictFile
            db_file = $dbFile
        }
        data_file_settings = [ordered]@{
            extension = $ext
            index_column = $indexColumn
            date_column = $dateColumn
        }
        dict_file_settings = [ordered]@{
            extension = $dictExt
            add_separator = $addSeparator
            fts_separator = $ftsSeparator
            col_indexes = [ordered]@{
                action = $colAction
                match = $colMatch
                search = $colSearch
                term = $colTerm
            }
        }
        database_settings = [ordered]@{
            table_name = $tableName
        }
        read_settings = [ordered]@{
            from_csv = [ordered]@{
                separator = $readSeparator
                encoding = $readEncoding
                decimal_comma = $readDecimalComma
                skip_rows = $readSkipRows
                has_header = $readHasHeader
                ignore_errors = $readIgnoreErrors
                infer_schema_length = $readInferSchemaLength
            }
        }
        export_settings = [ordered]@{
            to_csv = [ordered]@{
                chunk_size = $exportChunkSize
                include_bom = $exportIncludeBom
                separator = $exportSeparator
                decimal_comma = $exportDecimalComma
                include_header = $exportIncludeHeader
                compression = $exportCompression
            }
        }
        clear_export_folder = $clearExportFolder
        force = $force
        deduplicate = $deduplicate
    }

    $logConfig = [ordered]@{
        version = 1
        disable_existing_loggers = $false
        formatters = [ordered]@{
            basic = [ordered]@{
                class = 'logging.Formatter'
                format = '%(asctime)s - %(levelname)s - %(message)s - %(name)s '
                datefmt = '%d-%m-%y %I:%M:%S %p'
            }
        }
        handlers = [ordered]@{
            console = [ordered]@{
                class = 'logging.StreamHandler'
                formatter = 'basic'
                level = 'INFO'
                stream = 'ext://sys.stdout'
            }
            rotating_file = [ordered]@{
                class = 'logging.handlers.RotatingFileHandler'
                level = 'INFO'
                formatter = 'basic'
                filename = 'log.log'
                maxBytes = 2000000
                backupCount = 2
                encoding = 'utf-8'
            }
        }
        loggers = [ordered]@{
            __main__ = [ordered]@{
                handlers = @('rotating_file')
                level = 'INFO'
                propagate = $false
            }
        }
        root = [ordered]@{
            level = 'INFO'
            handlers = @('console', 'rotating_file')
        }
    }

    Convert-ToJsonFile -Object $appConfig -Path (Join-Path $settingsDir 'app_config.json5')
    Convert-ToJsonFile -Object $logConfig -Path (Join-Path $settingsDir 'log_config.json5')

    return [pscustomobject]@{
        BaseDir = $tempBase
        SettingsDir = $settingsDir
        ImportFolder = $importFolder
        DataExtension = $ext
    }
}

function Remove-TempSettings([string]$Path) {
    if ([string]::IsNullOrWhiteSpace($Path)) { return }
    if (-not (Test-Path -LiteralPath $Path)) { return }
    Remove-Item -LiteralPath $Path -Recurse -Force -ErrorAction SilentlyContinue
}

function Invoke-MkoCleaningRun([string]$ConfigFilePath) {
    $configPathResolved = $ConfigFilePath
    if (-not [System.IO.Path]::IsPathRooted($configPathResolved)) {
        $configPathResolved = Join-Path (Get-Location).Path $configPathResolved
    }
    $configPathResolved = [System.IO.Path]::GetFullPath($configPathResolved)

    if (-not (Test-Path -LiteralPath $configPathResolved -PathType Leaf)) {
        throw "INI config file not found: $configPathResolved"
    }

    $iniDir = Split-Path -Parent $configPathResolved
    $tempSettingsBase = $null

    try {
        Write-Info "Config: $configPathResolved"

        $ini = Read-IniFile -Path $configPathResolved

        # --- Required settings ---
        $reportDirRaw = Get-TrimmedOrEmpty (Get-IniValue $ini 'run' 'report_dir' '')
        if ([string]::IsNullOrWhiteSpace($reportDirRaw)) {
            throw "Missing required setting [run] report_dir in '$configPathResolved'."
        }
        $reportDir = Resolve-PathFromBase -BaseDir $iniDir -PathText $reportDirRaw
        if (-not (Test-Path -LiteralPath $reportDir -PathType Container)) {
            throw "Report directory does not exist: $reportDir (from [run] report_dir='$reportDirRaw')."
        }
        $reportDir = (Resolve-Path -LiteralPath $reportDir).Path
        Write-Ok "Report directory: $reportDir"

        # --- Optional settings ---
        $dictPathRaw = Get-TrimmedOrEmpty (Get-IniValue $ini 'run' 'dict_path' '')
        $dictPath = $null
        if (-not [string]::IsNullOrWhiteSpace($dictPathRaw)) {
            $dictExpanded = [Environment]::ExpandEnvironmentVariables($dictPathRaw.Trim())
            $dictCandidates = @()
            if ([System.IO.Path]::IsPathRooted($dictExpanded)) {
                $dictCandidates += [System.IO.Path]::GetFullPath($dictExpanded)
            } else {
                # mko_data_cleaner resolves relative --dict-path against report_dir; try that first, then INI dir.
                $dictCandidates += [System.IO.Path]::GetFullPath((Join-Path $reportDir $dictExpanded))
                $dictCandidates += [System.IO.Path]::GetFullPath((Join-Path $iniDir $dictExpanded))
            }
            $dictResolved = $null
            foreach ($cand in $dictCandidates) {
                if (Test-Path -LiteralPath $cand -PathType Leaf) { $dictResolved = $cand; break }
            }
            if (-not $dictResolved) {
                $checked = ($dictCandidates | ForEach-Object { " - $_" }) -join [Environment]::NewLine
                throw "Dictionary file does not exist (from [run] dict_path='$dictPathRaw'). Checked:`n$checked"
            }
            $dictPath = (Resolve-Path -LiteralPath $dictResolved).Path
            Write-Ok "Dictionary file: $dictPath"
        } else {
            Write-Info "Dictionary file: not set (module default from config data_paths.dict_file will be used)."
        }

        $pythonExeRaw = Get-TrimmedOrEmpty (Get-IniValue $ini 'run' 'python_exe' '')
        $pythonExe = Resolve-PythonExecutable -Requested $pythonExeRaw -IniDir $iniDir
        if (-not $pythonExe) {
            $hint = if ([string]::IsNullOrWhiteSpace($pythonExeRaw)) {
                "Auto-detection did not find a working Python (tried py/python/python3). Set [run] python_exe or run 01-init-environment.ps1."
            } else {
                "Configured python_exe '$pythonExeRaw' was not found or is not runnable."
            }
            throw "Python executable not found. $hint"
        }
        Write-Ok "Python: $pythonExe"

        if (-not (Test-PythonHasMko -PythonExe $pythonExe)) {
            throw "Python '$pythonExe' cannot import mko_data_cleaner. Run 01-init-environment.ps1 or set [run] python_exe to the correct interpreter."
        }
        Write-Ok "mko_data_cleaner import: OK"

        # --- Settings dir: explicit or generated from INI ---
        $settingsDirRaw = Get-TrimmedOrEmpty (Get-IniValue $ini 'run' 'settings_dir' '')
        $settingsBaseDir = $null
        $keepTemp = Parse-BoolValue (Get-IniValue $ini 'run' 'keep_temp_settings' 'false') 'run.keep_temp_settings'

        $importFolder = Get-IniValue $ini 'data_paths' 'import_folder' 'raw_data'
        $dataExtension = Get-IniValue $ini 'data_file_settings' 'extension' 'gz'
        $defaultDictFile = Get-IniValue $ini 'data_paths' 'dict_file' 'dict/merged_dictionary.csv'

        if (-not [string]::IsNullOrWhiteSpace($settingsDirRaw)) {
            $settingsBaseDir = Resolve-PathFromBase -BaseDir $iniDir -PathText $settingsDirRaw
            if (-not (Test-Path -LiteralPath $settingsBaseDir -PathType Container)) {
                throw "Configured settings_dir does not exist: $settingsBaseDir (from [run] settings_dir='$settingsDirRaw')."
            }
            $settingsBaseDir = (Resolve-Path -LiteralPath $settingsBaseDir).Path
            $appCfg = Join-Path $settingsBaseDir 'settings\app_config.json5'
            $logCfg = Join-Path $settingsBaseDir 'settings\log_config.json5'
            if (-not (Test-Path -LiteralPath $appCfg -PathType Leaf)) {
                throw "settings_dir is missing settings/app_config.json5: $appCfg"
            }
            if (-not (Test-Path -LiteralPath $logCfg -PathType Leaf)) {
                throw "settings_dir is missing settings/log_config.json5: $logCfg"
            }
            try {
                $cfgObj = Get-Content -LiteralPath $appCfg -Raw | ConvertFrom-Json -ErrorAction Stop
                if ($cfgObj.data_paths -and $cfgObj.data_paths.import_folder) { $importFolder = [string]$cfgObj.data_paths.import_folder }
                if ($cfgObj.data_paths -and $cfgObj.data_paths.dict_file) { $defaultDictFile = [string]$cfgObj.data_paths.dict_file }
                if ($cfgObj.data_file_settings -and $cfgObj.data_file_settings.extension) { $dataExtension = [string]$cfgObj.data_file_settings.extension }
            } catch {
                Write-Info "Warning: could not parse existing app_config.json5 for preflight ($($_.Exception.Message)). Using INI/default values for path checks."
            }
            Write-Ok "Settings dir (explicit): $settingsBaseDir"
            Write-Info "INI [data_paths]/[data_file_settings]/[export_settings]/[read_settings.*]/[dict_file_settings]/[database_settings]/[options] values are NOT applied when settings_dir is set (the existing settings files are used as-is)."
        } else {
            $temp = New-TempSettingsBase -Ini $ini
            $tempSettingsBase = $temp.BaseDir
            $settingsBaseDir = $temp.BaseDir
            $importFolder = $temp.ImportFolder
            $dataExtension = $temp.DataExtension
            Write-Ok "Settings dir (generated from INI): $settingsBaseDir"
            if ($keepTemp) {
                Write-Info "keep_temp_settings=true: generated settings will be kept."
            }
        }

        # --- Validate effective paths/settings ---
        $extNorm = ([string]$dataExtension).Trim().TrimStart('.')
        if ([string]::IsNullOrWhiteSpace($extNorm)) {
            throw "data_file_settings.extension is empty."
        }
        $allowedExt = @('csv', 'gz')
        if ($allowedExt -notcontains $extNorm.ToLowerInvariant()) {
            throw "Unsupported data_file_settings.extension '$extNorm'. Supported: csv, gz."
        }

        $importPath = Join-Path $reportDir $importFolder
        if (-not (Test-Path -LiteralPath $importPath -PathType Container)) {
            throw "Import folder does not exist: $importPath (data_paths.import_folder='$importFolder', report_dir='$reportDir')."
        }
        $importPath = (Resolve-Path -LiteralPath $importPath).Path
        $inputFiles = @(Get-ChildItem -LiteralPath $importPath -File -Filter "*.$extNorm" -ErrorAction SilentlyContinue)
        if ($inputFiles.Count -eq 0) {
            $sample = @(Get-ChildItem -LiteralPath $importPath -File -ErrorAction SilentlyContinue | Select-Object -First 5 -ExpandProperty Name)
            $sampleText = if ($sample.Count -gt 0) { " Existing files (sample): $($sample -join ', ')." } else { '' }
            throw "No input files matching '*.$extNorm' were found in '$importPath'.$sampleText"
        }
        Write-Ok "Input files: $($inputFiles.Count) file(s) matching '*.$extNorm' in $importPath"

        if ([string]::IsNullOrWhiteSpace($dictPathRaw)) {
            $dictResolvedDefault = [System.IO.Path]::GetFullPath((Join-Path $reportDir $defaultDictFile))
            if (-not (Test-Path -LiteralPath $dictResolvedDefault -PathType Leaf)) {
                throw "Default dictionary file does not exist: $dictResolvedDefault (data_paths.dict_file='$defaultDictFile'). Set [run] dict_path or fix data_paths.dict_file."
            }
            Write-Ok "Dictionary file (default): $dictResolvedDefault"
        }

        # --- Build CLI args ---
        $clear = Parse-BoolValue (Get-IniValue $ini 'options' 'clear_export_folder' 'false') 'options.clear_export_folder'
        $force = Parse-BoolValue (Get-IniValue $ini 'options' 'force' 'false') 'options.force'
        $deduplicate = Parse-BoolValue (Get-IniValue $ini 'options' 'deduplicate' 'false') 'options.deduplicate'
        $verbose = Parse-BoolValue (Get-IniValue $ini 'options' 'verbose' 'true') 'options.verbose'

        $cliArgs = @(
            '-m', 'mko_data_cleaner.app', 'run',
            $reportDir,
            '--settings-dir', $settingsBaseDir
        )
        if ($dictPath) {
            $cliArgs += @('--dict-path', $dictPath)
        }
        if ($clear) { $cliArgs += '--clear-export-folder' } else { $cliArgs += '--no-clear-export-folder' }
        if ($force) { $cliArgs += '--force' } else { $cliArgs += '--no-force' }
        if ($deduplicate) { $cliArgs += '--deduplicate' }
        if ($verbose) {
            $cliArgs += '--verbose'
        } else {
            Write-Info "Note: options.verbose=false requested, but mko_data_cleaner CLI has no --no-verbose flag; running with default CLI verbosity."
        }

        $displayArgs = foreach ($a in $cliArgs) {
            if ($a -match '[\s"]') { '"' + ($a -replace '"', '\"') + '"' } else { $a }
        }
        Write-Step 'Execution'
        Write-Info "Command: $pythonExe $($displayArgs -join ' ')"
        Write-Host ''

        # Run as a direct console child process (no PowerShell pipeline capture).
        # This preserves live progress rendering in Windows PowerShell 5.1 consoles
        # and prevents Python stdout from polluting this function's return value.
        $psi = New-Object System.Diagnostics.ProcessStartInfo
        $psi.FileName = $pythonExe
        $quotedArgs = foreach ($a in $cliArgs) {
            if ($null -eq $a -or $a.Length -eq 0) {
                '""'
            } elseif ($a -match '[\s"]') {
                $escaped = $a -replace '(\\*)"', '$1$1\"'
                $escaped = $escaped -replace '(\\+)$', '$1$1'
                '"' + $escaped + '"'
            } else {
                $a
            }
        }
        $psi.Arguments = ($quotedArgs -join ' ')
        $psi.UseShellExecute = $false

        $prevConsoleOutputEncoding = $null
        $prevPythonIoEncoding = $null
        $hadPythonIoEncoding = Test-Path -LiteralPath Env:\PYTHONIOENCODING
        try {
            try { $prevConsoleOutputEncoding = [Console]::OutputEncoding } catch { $prevConsoleOutputEncoding = $null }
            try { [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false) } catch { }
            if ($hadPythonIoEncoding) { $prevPythonIoEncoding = $env:PYTHONIOENCODING }
            $env:PYTHONIOENCODING = 'utf-8'

            $proc = [System.Diagnostics.Process]::Start($psi)
            if ($null -eq $proc) {
                throw "Failed to start Python process: $pythonExe"
            }
            $proc.WaitForExit()
            $exitCode = $proc.ExitCode
        }
        finally {
            if ($hadPythonIoEncoding) {
                $env:PYTHONIOENCODING = $prevPythonIoEncoding
            } else {
                Remove-Item -LiteralPath Env:\PYTHONIOENCODING -ErrorAction SilentlyContinue
            }
            if ($null -ne $prevConsoleOutputEncoding) {
                try { [Console]::OutputEncoding = $prevConsoleOutputEncoding } catch { }
            }
        }
        if ($exitCode -ne 0) {
            throw "mko_data_cleaner exited with code $exitCode."
        }

        Write-Step 'Result'
        Write-Ok "Cleaning completed successfully."
        return 0
    }
    catch {
        Write-Step 'Result'
        Write-Fail $_.Exception.Message
        if ($_.InvocationInfo -and $_.InvocationInfo.PositionMessage) {
            Write-Host $_.InvocationInfo.PositionMessage.Trim()
        }
        return 1
    }
    finally {
        $keepTempFinal = $false
        try {
            if (Test-Path -LiteralPath $configPathResolved -PathType Leaf) {
                $iniForCleanup = Read-IniFile -Path $configPathResolved
                $keepTempFinal = Parse-BoolValue (Get-IniValue $iniForCleanup 'run' 'keep_temp_settings' 'false') 'run.keep_temp_settings'
            }
        } catch {
            # Ignore cleanup-setting parse errors; default is to remove temp.
        }
        if ($tempSettingsBase -and -not $keepTempFinal) {
            Remove-TempSettings -Path $tempSettingsBase
            Write-Info "Temporary settings removed: $($tempSettingsBase)"
        } elseif ($tempSettingsBase -and $keepTempFinal) {
            Write-Info "Temporary settings kept: $($tempSettingsBase)"
        }
    }
}

$script:ExitCode = 1
$explicitConfigPath = -not [string]::IsNullOrWhiteSpace($ConfigPath)

try {
    # Resolve script directory robustly. $PSScriptRoot can be empty in some launch
    # contexts (e.g. certain PowerShell 5.1 invocation modes), which would break
    # relative path resolution and made the old param default fail before the body ran.
    $script:ScriptBaseDir = $PSScriptRoot
    if ([string]::IsNullOrWhiteSpace($script:ScriptBaseDir) -and -not [string]::IsNullOrWhiteSpace($PSCommandPath)) {
        $script:ScriptBaseDir = Split-Path -Parent $PSCommandPath
    }
    if ([string]::IsNullOrWhiteSpace($script:ScriptBaseDir)) {
        $commandPath = $MyInvocation.MyCommand.Path
        if (-not [string]::IsNullOrWhiteSpace($commandPath)) {
            $script:ScriptBaseDir = Split-Path -Parent $commandPath
        }
    }
    if ([string]::IsNullOrWhiteSpace($script:ScriptBaseDir)) {
        $script:ScriptBaseDir = (Get-Location).Path
    }

    Write-Step 'mko_data_cleaner minimal run (INI-driven)'

    if ($explicitConfigPath) {
        $configPathResolved = $ConfigPath
        if (-not [System.IO.Path]::IsPathRooted($configPathResolved)) {
            $configPathResolved = Join-Path (Get-Location).Path $configPathResolved
        }
        $configPathResolved = [System.IO.Path]::GetFullPath($configPathResolved)
        $script:ExitCode = Invoke-MkoCleaningRun -ConfigFilePath $configPathResolved
    }
    else {
        $iniFiles = @(Get-ChildItem -LiteralPath $script:ScriptBaseDir -File -Filter '02-run-cleaning*.ini' -ErrorAction SilentlyContinue | Sort-Object Name)
        if ($iniFiles.Count -eq 0) {
            throw "No config files found in '$script:ScriptBaseDir' matching '02-run-cleaning*.ini'."
        }

        $selectedConfigs = @()
        if ($iniFiles.Count -eq 1) {
            $selectedConfigs = @($iniFiles[0].FullName)
            Write-Info "Found 1 config file, running it: $($iniFiles[0].Name)"
        }
        else {
            Write-Host ''
            Write-Host 'Available config files:'
            for ($i = 0; $i -lt $iniFiles.Count; $i++) {
                Write-Host ("  [{0}] {1}" -f ($i + 1), $iniFiles[$i].Name)
            }
            Write-Host '  [A] All'
            Write-Host '  [Q] Quit'
            Write-Host ''
            $choice = Read-Host 'Select config number, A for all, or Q to quit'
            $choiceTrim = Get-TrimmedOrEmpty $choice
            if ([string]::IsNullOrWhiteSpace($choiceTrim) -or $choiceTrim -ieq 'Q') {
                Write-Info 'Cancelled.'
                $script:ExitCode = 0
                exit $script:ExitCode
            }
            if ($choiceTrim -ieq 'A') {
                $selectedConfigs = @($iniFiles | ForEach-Object { $_.FullName })
            }
            else {
                $idx = 0
                if (-not [int]::TryParse($choiceTrim, [ref]$idx)) {
                    throw "Invalid selection: '$choiceTrim'. Enter a number, A, or Q."
                }
                if ($idx -lt 1 -or $idx -gt $iniFiles.Count) {
                    throw "Selection out of range: $idx. Enter a number between 1 and $($iniFiles.Count), A, or Q."
                }
                $selectedConfigs = @($iniFiles[$idx - 1].FullName)
            }
        }

        $script:ExitCode = 0
        for ($i = 0; $i -lt $selectedConfigs.Count; $i++) {
            $cfg = $selectedConfigs[$i]
            if ($selectedConfigs.Count -gt 1) {
                Write-Step ("Run {0}/{1}: {2}" -f ($i + 1), $selectedConfigs.Count, (Split-Path -Leaf $cfg))
            }
            $rc = Invoke-MkoCleaningRun -ConfigFilePath $cfg
            if ($rc -ne 0) {
                $script:ExitCode = $rc
                Write-Fail "Stopping on first error (failed: $(Split-Path -Leaf $cfg))."
                break
            }
        }

        if ($script:ExitCode -eq 0 -and $selectedConfigs.Count -gt 1) {
            Write-Step 'Result'
            Write-Ok "All selected configs completed successfully ($($selectedConfigs.Count) run(s))."
        }
    }
}
catch {
    Write-Step 'Result'
    Write-Fail $_.Exception.Message
    if ($_.InvocationInfo -and $_.InvocationInfo.PositionMessage) {
        Write-Host $_.InvocationInfo.PositionMessage.Trim()
    }
    $script:ExitCode = 1
}

Write-Host ''
Write-Host "Exit code: $($script:ExitCode)"
Wait-ScriptClose
exit $script:ExitCode

