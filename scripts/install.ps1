# Installs the newest release of Yonder as %LOCALAPPDATA%\Programs\yonder\yonder.exe, or updates it:
#
#   irm https://github.com/calebj0seph/yonder/releases/latest/download/install.ps1 | iex
#
# Has to run in Windows PowerShell 5.1. Its default execution policy blocks `Expand-Archive` and `Get-FileHash`, so .NET
# unpacks the archive and computes the checksum.

# The block keeps the variables out of the calling shell.
& {
    $ErrorActionPreference = 'Stop'
    # The progress bar makes downloads in Windows PowerShell 5.1 much slower.
    $ProgressPreference = 'SilentlyContinue'

    $downloads = 'https://github.com/calebj0seph/yonder/releases/latest/download'
    $directory = "$env:LOCALAPPDATA\Programs\yonder"

    # The variable of the machine names the real processor, even in an emulated PowerShell.
    $processor = [Environment]::GetEnvironmentVariable('PROCESSOR_ARCHITECTURE', 'Machine')
    $archive = switch ($processor) {
        'AMD64' { 'yonder-windows-x86_64' }
        'ARM64' { 'yonder-windows-aarch64' }
        default { throw "Yonder has no release for Windows on $processor." }
    }

    $temporary = "$directory\install-$([IO.Path]::GetRandomFileName())"
    New-Item -ItemType Directory -Force $temporary | Out-Null
    try {
        Write-Host "Downloading $archive.zip"
        Invoke-WebRequest -UseBasicParsing "$downloads/$archive.zip" -OutFile "$temporary\$archive.zip"
        Invoke-WebRequest -UseBasicParsing "$downloads/SHA256SUMS" -OutFile "$temporary\SHA256SUMS"

        $content = [IO.File]::ReadAllBytes("$temporary\$archive.zip")
        $hash = [Security.Cryptography.SHA256]::Create().ComputeHash($content)
        # In upper case, unlike in `SHA256SUMS`, but `-notcontains` ignores case.
        $checksum = [BitConverter]::ToString($hash) -replace '-'
        if ((Get-Content -LiteralPath "$temporary\SHA256SUMS") -notcontains "$checksum  $archive.zip") {
            throw "The checksum of $archive.zip is wrong, so nothing was installed. Run the command again."
        }

        Add-Type -AssemblyName System.IO.Compression.FileSystem
        [IO.Compression.ZipFile]::ExtractToDirectory("$temporary\$archive.zip", $temporary)
        # Also shows that the program runs on this system, before it replaces the old one.
        $version = & "$temporary\$archive\yonder.exe" --version
        if ($LASTEXITCODE -ne 0) { throw 'The new yonder.exe does not run on this system, so nothing was installed.' }
        try {
            # `Move-Item -Force` would hide the reason if the old program can't be deleted.
            [IO.File]::Delete("$directory\yonder.exe")
            [IO.File]::Move("$temporary\$archive\yonder.exe", "$directory\yonder.exe")
        } catch {
            throw "Could not replace yonder.exe: $($_.Exception.GetBaseException().Message) " +
                'If Yonder is running, run `yonder daemon stop` and then install again.'
        }
        Write-Host "Installed $version as $directory\yonder.exe"
    } finally {
        Remove-Item -Recurse -Force -LiteralPath $temporary
    }

    # `[Environment]::SetEnvironmentVariable` would change the type of the value, which breaks entries with a variable,
    # such as `%USERPROFILE%\bin`.
    $environment = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey('Environment', $true)
    $path = $environment.GetValue('Path', '', 'DoNotExpandEnvironmentNames')
    if (([Environment]::ExpandEnvironmentVariables($path) -split ';') -notcontains $directory) {
        $type = if ($path) { $environment.GetValueKind('Path') } else { 'ExpandString' }
        $environment.SetValue('Path', "$directory;$path", $type)
        # Deleting a variable that doesn't exist changes nothing, but tells Windows to read the new `Path`. PowerShell
        # would pass `$null` as an empty string, which creates the variable in newer versions.
        [Environment]::SetEnvironmentVariable('YONDER_INSTALL', [NullString]::Value, 'User')
        Write-Host 'Added this directory to your PATH. Open a new terminal to run `yonder`.'
    }
}
