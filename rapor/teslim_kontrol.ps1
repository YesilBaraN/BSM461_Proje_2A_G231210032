# Teslim oncesi SALT-OKUNUR kontrol. Hicbir sey degistirmez, etiket atmaz, gondermez.
#   powershell -ExecutionPolicy Bypass -File rapor\teslim_kontrol.ps1
# Bu dosya yalnizca ASCII karakter icerir (Windows PowerShell 5.1 kodlama sorunu icin).
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
$ok = 0; $sorun = 0
function Sonuc($tamam, $mesaj) { if ($tamam) { Write-Host "  [TAMAM] $mesaj" -ForegroundColor Green; $script:ok++ } else { Write-Host "  [EKSIK] $mesaj" -ForegroundColor Red; $script:sorun++ } }

Write-Host "1) Git"
$durum = git status --porcelain
Sonuc ([string]::IsNullOrWhiteSpace($durum)) "calisma agaci temiz (commit edilmemis degisiklik yok)"
git fetch -q 2>$null
$onde = (git rev-list --count "origin/main..HEAD") ; $geride = (git rev-list --count "HEAD..origin/main")
Sonuc (($onde -eq "0") -and ($geride -eq "0")) "yerel ve uzak ayni (gonderilmemis: $onde, uzakta yeni: $geride)"
$etiket = git tag -l teslim
Sonuc (-not [string]::IsNullOrWhiteSpace($etiket)) "'teslim' etiketi var"
if ($etiket) {
  $e = git rev-parse "teslim^{commit}"; $h = git rev-parse HEAD
  Sonuc ($e -eq $h) "etiket HEAD'i gosteriyor ($($e.Substring(0,7)))"
  $uzakEtiket = git ls-remote --tags origin teslim
  Sonuc (-not [string]::IsNullOrWhiteSpace($uzakEtiket)) "etiket GitHub'a gonderilmis"
}

Write-Host "2) GitHub deposu"
$gorunur = gh repo view --json visibility --jq .visibility 2>$null
Sonuc ($gorunur -eq "PUBLIC") "depo acik (simdi: $gorunur)"
$ortak = gh api repos/YesilBaraN/BSM461_Proje_2A_G231210032/collaborators --jq ".[].login" 2>$null
Sonuc (($ortak -contains "ahmtgrkem") -and ($ortak -contains "Wujin0")) "uc uye de depoya erisebiliyor"

Write-Host "3) Rapor"
$html = Get-Content -Raw -Encoding UTF8 rapor\rapor.html
$katki = [regex]::Match($html, '(?s)<h1>13\. .*?</table>').Value
$dolu = ([regex]::Matches($katki, '<td>([^<]*)</td>') | Where-Object { $_.Groups[1].Value.Trim().Length -gt 0 -and $_.Groups[1].Value -notmatch 'G2312' } ).Count
Sonuc ($dolu -ge 3) "katki beyani tablosu dolu (dolu hucre: $dolu; her uye icin en az 1)"
foreach ($p in @("BSM461_Proje_2A_G231210032.pdf", "BSM461_Proje_2A_G231210032_sunum.pdf")) {
  $f = Join-Path "rapor" $p
  Sonuc (Test-Path $f) "$p var"
}
$pdf = Get-Item rapor\BSM461_Proje_2A_G231210032.pdf -ErrorAction SilentlyContinue
$kaynak = Get-Item rapor\rapor.html
Sonuc ($pdf -and ($pdf.LastWriteTime -ge $kaynak.LastWriteTime)) "rapor PDF'i rapor.html'den yeni"
if ($pdf -and (Get-Command pdftotext -ErrorAction SilentlyContinue)) {
  $metin = pdftotext -enc UTF-8 $pdf.FullName - | Out-String
  Sonuc ($metin -match '[0-9a-f]{40}') "PDF kapaginda 40 haneli commit kimligi goruluyor"
}

Write-Host "4) Kanit dosyalari"
foreach ($d in @("kanit\ortam.png", "kanit\senaryo.txt", "kanit\olcumler.csv", "README.md", "docker-compose.yml")) { Sonuc (Test-Path $d) "$d" }
Sonuc ((Get-ChildItem kanit -Filter "spark-ui-*.png").Count -ge 2) "Spark UI goruntuleri (spark-ui-*.png)"
Sonuc ((Get-ChildItem kanit -Filter "explain-*.txt").Count -ge 1) "explain ciktilari"
Sonuc ((Get-ChildItem kanit -Filter "kirilma-deneyi*").Count -ge 1) "kirilma deneyi kaniti"

Write-Host ""
Write-Host "Sonuc: $ok tamam, $sorun eksik" -ForegroundColor $(if ($sorun -eq 0) { "Green" } else { "Yellow" })
Write-Host "Not: katki beyani, kendi bilgisayarinizda kurulum denemesi ve yedek ekran kaydi bu betikle KONTROL EDILEMEZ."
