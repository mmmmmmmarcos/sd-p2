<#
  Lanza varias WS (monitor + engine) y varios operarios de golpe, cada uno en su ventana.
  Usa wm.ps1 por debajo, asi que lee las direcciones de Railway de lab.env.

  Ejemplos:
    .\wm-multi.ps1 -WS 3 -FO 2                       # WS-01..WS-03 y FO-01..FO-02
    .\wm-multi.ps1 -WS 2 -WSInicio 4                 # WS-04 y WS-05
    .\wm-multi.ps1 -FO 5 -Peticiones WM_FO\peticiones.txt   # 5 operarios leyendo el fichero
    .\wm-multi.ps1 -WS 2 -WSInicio 4 -Nombres "Parque Este","Plaza Mayor"   # con nombre propio
    .\wm-multi.ps1 -WS 2 -IDs "WS-10","WS-11" -Nombres "Parque Este","Plaza Mayor"   # eliges el ID
    .\wm-multi.ps1 -FO 2 -IDsFO "FO-04","FO-05"      # eliges el ID de los operarios
    .\wm-multi.ps1 -WS 3 -Preguntar                  # te pregunta ID y nombre de cada estacion
    .\wm-multi.ps1 -Parar                            # para todos los contenedores wm-*

  Las WS 1-3 usan su ubicacion registrada (Parque Norte, Jardin Central, Parque Sur);
  las demas se registran como "Zona WS-xx".
#>
param(
    [int]$WS = 0,
    [int]$FO = 0,
    [int]$WSInicio = 1,
    [int]$FOInicio = 1,
    [string]$Peticiones = "",
    [string[]]$Nombres = @(),
    [string[]]$IDs = @(),
    [string[]]$IDsFO = @(),
    [switch]$Preguntar,
    [switch]$Parar
)

$ErrorActionPreference = "Stop"
$wm = Join-Path $PSScriptRoot "wm.ps1"
$conocidas = @{ "WS-01" = "Parque Norte"; "WS-02" = "Jardin Central"; "WS-03" = "Parque Sur" }

if ($Parar) { & $wm parar; return }
if ($WS -le 0 -and $FO -le 0) { Get-Content $PSCommandPath -TotalCount 19 | Select-Object -Skip 1 | Out-Host; return }

# Construye la imagen una sola vez (wm.ps1 la construye si falta, pero asi no se repite por ventana)
docker image inspect wm-sd *> $null
if ($LASTEXITCODE -ne 0) { & $wm construir }

for ($i = $WSInicio; $i -lt $WSInicio + $WS; $i++) {
    $k = $i - $WSInicio
    $id = "WS-{0:00}" -f $i
    if ($IDs.Count -gt $k -and $IDs[$k]) { $id = $IDs[$k].Trim().ToUpper() }                  # -IDs "WS-10","WS-11"
    elseif ($Preguntar) {
        $r = Read-Host "ID de la estacion (Enter = $id)"
        if ($r) { $id = $r.Trim().ToUpper() }
    }
    $nombre = $null
    if ($Nombres.Count -gt $k) { $nombre = $Nombres[$k] }                                     # -Nombres "A","B"
    elseif ($Preguntar) { $nombre = Read-Host "Nombre para $id (Enter = por defecto)" }       # -Preguntar
    if (-not $nombre -and $conocidas.ContainsKey($id)) { $nombre = $conocidas[$id] }
    if ($nombre) { & $wm ws $id $nombre } else { & $wm ws $id }
    Start-Sleep -Seconds 1
}

for ($i = $FOInicio; $i -lt $FOInicio + $FO; $i++) {
    $id = "FO-{0:00}" -f $i
    if ($IDsFO.Count -gt ($i - $FOInicio) -and $IDsFO[$i - $FOInicio]) { $id = $IDsFO[$i - $FOInicio].Trim().ToUpper() }
    if ($Peticiones) { & $wm fo $id $Peticiones } else { & $wm fo $id }
    Start-Sleep -Milliseconds 500
}

Write-Host "Lanzado: $WS WS y $FO operarios. Estado: .\wm.ps1 estado | Parar: .\wm-multi.ps1 -Parar" -ForegroundColor Green
