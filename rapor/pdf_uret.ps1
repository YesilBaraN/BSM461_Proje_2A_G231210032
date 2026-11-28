# Rapor ve sunum PDF'lerini uretir (Windows, Microsoft Edge). Bu dosya yalnizca ASCII karakter icerir.
#   powershell -ExecutionPolicy Bypass -File rapor\pdf_uret.ps1                    -> commit kimligi yeri bos kalir
#   powershell -ExecutionPolicy Bypass -File rapor\pdf_uret.ps1 -Commit <kimlik>   -> kapaga teslim commit kimligi yazilir
param([string]$Commit = "")
$klasor = $PSScriptRoot
$edge = "${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe"
if (-not (Test-Path $edge)) { $edge = "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe" }
if (-not (Test-Path $edge)) { Write-Error "Microsoft Edge bulunamadi"; exit 1 }
$profil = Join-Path $env:TEMP "bsm461-edge-pdf"

function Uret($kaynak, $cikti) {
  $html = [System.IO.File]::ReadAllText((Join-Path $klasor $kaynak), [System.Text.Encoding]::UTF8)
  if ($Commit) { $html = $html.Replace("{{TESLIM_COMMIT}}", $Commit) }
  else { $html = $html.Replace("{{TESLIM_COMMIT}}", "[git rev-parse teslim ciktisi]") }
  $gecici = Join-Path $klasor ("_gecici_" + $kaynak)
  [System.IO.File]::WriteAllText($gecici, $html, (New-Object System.Text.UTF8Encoding($false)))
  $pdf = Join-Path $klasor $cikti
  if (Test-Path -LiteralPath $pdf) { Remove-Item -LiteralPath $pdf }
  $adres = ([System.Uri]$gecici).AbsoluteUri
  $arg = @("--headless=new", "--disable-gpu", "--no-first-run", "--no-pdf-header-footer", "--user-data-dir=$profil",
           "--virtual-time-budget=10000", "--print-to-pdf=$pdf", $adres) | ForEach-Object { '"' + $_ + '"' }
  $p = Start-Process -FilePath $edge -ArgumentList $arg -PassThru
  if (-not $p.WaitForExit(90000)) { $p.Kill() }
  for ($i = 0; $i -lt 20 -and -not (Test-Path -LiteralPath $pdf); $i++) { Start-Sleep -Milliseconds 500 }
  Remove-Item -LiteralPath $gecici
  if (Test-Path -LiteralPath $pdf) { "uretildi: $cikti ($([math]::Round((Get-Item -LiteralPath $pdf).Length / 1KB)) KB)" }
  else { Write-Error "uretilemedi: $cikti" }
}

Uret "rapor.html" "BSM461_Proje_2A_G231210032.pdf"
if (Test-Path (Join-Path $klasor "sunum.html")) { Uret "sunum.html" "BSM461_Proje_2A_G231210032_sunum.pdf" }
