<#
  WaterManagement - script de despliegue del LABORATORIO (Windows / PowerShell) - Release 2

  La parte cloud (Kafka + WM_Registry + WM_Central/API_Central + SQLite + Front) esta en Railway. Este script
  lanza en los PCs del laboratorio los modulos WM_WS (monitor + engine), WM_FO y WM_W, cada uno en su propia
  ventana y dentro de Docker (no hace falta ningun IDE ni recompilar).

  Primero edita lab.env con las direcciones de Railway (CENTRAL, BROKER, REGISTRY, API) y la API key de OpenWeather.

  Uso:
    .\wm.ps1 construir                                  # construye la imagen (una vez, antes de la correccion)
    .\wm.ps1 ws       WS-01 "Parque Norte"              # monitor + engine de una WS (2 ventanas)
    .\wm.ps1 monitor  WS-01 ["Parque Norte"]            # solo el monitor (menu: R alta, A autenticar, B baja...)
    .\wm.ps1 engine   WS-01                             # solo el engine
    .\wm.ps1 fo       FO-01 [peticiones.txt]            # operario (con fichero opcional)
    .\wm.ps1 clima                                      # WM_W, oficina meteorologica (ciudades en WM_W\ciudades.txt)
    .\wm.ps1 caer     wm-ws-01-e                        # simula un crash (mata el contenedor)
    .\wm.ps1 estado                                     # contenedores en marcha
    .\wm.ps1 parar                                      # para todos los contenedores wm-*
    .\wm.ps1 local                                      # (pruebas en casa) Kafka + Registry + Central + Front en local
    .\wm.ps1 panel                                      # abre el Front (panel web)

  La ubicacion del monitor es la que propone la opcion R (alta en WM_Registry). Con AUTOREGISTRO=1 en lab.env el
  alta se hace sola al arrancar. Sin alta en el Registry la Central DENIEGA la autenticacion.
#>
param(
    [Parameter(Position = 0)][string]$Accion = "ayuda",
    [Parameter(Position = 1)][string]$Id,
    [Parameter(Position = 2, ValueFromRemainingArguments = $true)][string[]]$Resto
)

$ErrorActionPreference = "Stop"
$Raiz = $PSScriptRoot
$Imagen = "wm-sd"
$Red = "wm-lab"

function Leer-Config {
    $cfg = @{ CENTRAL = "host.docker.internal:8080"; BROKER = "host.docker.internal:9092"; REGISTRY = "host.docker.internal:8443";
              API = "http://host.docker.internal:8000"; FRONT = "http://localhost:3000"; OPENWEATHER_KEY = "";
              WM_TOKEN_CLIMA = "clima-sd2627"; AUTOREGISTRO = "0" }
    $f = Join-Path $Raiz "lab.env"
    if (Test-Path $f) {
        foreach ($l in Get-Content $f) {
            if ($l -match '^\s*([A-Z_]+)\s*=\s*(.*?)\s*$') { $cfg[$Matches[1]] = $Matches[2] }
        }
    }
    if ($env:WM_AUTOREGISTRO) { $cfg.AUTOREGISTRO = $env:WM_AUTOREGISTRO }
    return $cfg
}

# IP del PC (no la del contenedor) para que la auditoria de la Central muestre desde donde se conecta cada modulo
function Ip-Local {
    try {
        $r = Get-NetRoute -DestinationPrefix "0.0.0.0/0" -ErrorAction Stop | Sort-Object RouteMetric | Select-Object -First 1
        $ip = (Get-NetIPAddress -InterfaceIndex $r.InterfaceIndex -AddressFamily IPv4 -ErrorAction Stop | Select-Object -First 1).IPAddress
        if ($ip) { return $ip }
    } catch { }
    return ""
}

function Asegurar-Docker {
    $ErrorActionPreference = "Continue"   # docker inspect falla a proposito si la imagen/red no existen
    docker info *> $null
    if ($LASTEXITCODE -ne 0) { throw "Docker no esta arrancado. Abre Docker Desktop y vuelve a intentarlo." }
    docker image inspect $Imagen *> $null
    if ($LASTEXITCODE -ne 0) { Write-Host "La imagen $Imagen no existe todavia: construyendo..." -ForegroundColor Yellow; Construir }
    docker network inspect $Red *> $null
    if ($LASTEXITCODE -ne 0) { docker network create $Red | Out-Null }
}

function Construir {
    Write-Host "Construyendo imagen $Imagen (compila WM_Central, WM_Registry, WM_WS, WM_FO y WM_W)..." -ForegroundColor Cyan
    docker build -t $Imagen $Raiz
    if ($LASTEXITCODE -ne 0) { throw "Fallo al construir la imagen" }
    Write-Host "Imagen $Imagen lista." -ForegroundColor Green
}

# Abre una ventana nueva con el contenedor en modo interactivo (-it) para poder usar su menu.
function Abrir-Ventana([string]$Titulo, [string]$Nombre, [string]$ArgsDocker) {
    $cmd = "`$host.UI.RawUI.WindowTitle = '$Titulo'; " +
           "docker rm -f $Nombre 2>`$null | Out-Null; " +
           "docker run --rm -it --init --name $Nombre --network $Red $ArgsDocker; " +
           "Write-Host ''; Write-Host '[$Titulo] proceso terminado. Cierra la ventana o relanzalo con wm.ps1.' -ForegroundColor Yellow"
    $enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($cmd))
    Start-Process powershell -ArgumentList @("-NoExit", "-NoProfile", "-EncodedCommand", $enc) | Out-Null
    Write-Host "  -> ventana '$Titulo' (contenedor $Nombre)" -ForegroundColor Green
}

function Nombre-Ws([string]$ws) { return "wm-" + $ws.ToLower() }

function Env-Ip {
    $ip = Ip-Local
    if ($ip) { return "-e WM_IP=$ip " }
    return ""
}

function Lanzar-Monitor([string]$ws, [string]$ubicacion) {
    $c = Leer-Config
    $n = (Nombre-Ws $ws) + "-m"
    $ubi = if ($ubicacion) { " `"$ubicacion`"" } else { "" }
    # La credencial de WM_Registry se guarda en datos_ws\<WS>\ (sobrevive a reinicios del contenedor)
    $datos = Join-Path $Raiz ("datos_ws\" + $ws)
    New-Item -ItemType Directory -Force $datos | Out-Null
    $auto = if ($c.AUTOREGISTRO -eq "1") { "-e WM_AUTOREGISTRO=1 " } else { "" }
    Abrir-Ventana "$ws MONITOR" $n "-v `"${datos}:/app/datos`" $(Env-Ip)$auto$Imagen java -cp 'lib/*:clases/ws' WM_WS_M 5000 $($c.CENTRAL) $($c.REGISTRY) $ws$ubi"
}

function Lanzar-Engine([string]$ws) {
    $c = Leer-Config
    $n = (Nombre-Ws $ws) + "-e"
    $datos = Join-Path $Raiz ("datos_ws\" + $ws)
    New-Item -ItemType Directory -Force $datos | Out-Null
    $monitor = (Nombre-Ws $ws) + "-m:5000"
    Abrir-Ventana "$ws ENGINE" $n "-v `"${datos}:/app/datos`" $Imagen java -cp 'lib/*:clases/ws' WM_WS_E $($c.BROKER) $monitor"
}

function Lanzar-FO([string]$fo, [string]$fichero) {
    $c = Leer-Config
    $n = "wm-" + $fo.ToLower()
    $extra = ""
    $arg = ""
    if ($fichero) {
        $ruta = (Resolve-Path $fichero).Path
        $dir = Split-Path $ruta -Parent
        $arg = " /app/entrada/" + (Split-Path $ruta -Leaf)
        $extra = "-v `"${dir}:/app/entrada:ro`" "
    }
    Abrir-Ventana "$fo OPERARIO" $n "$extra$(Env-Ip)$Imagen java -cp 'lib/*:clases/fo' WM_FO $($c.BROKER) $fo$arg"
}

function Lanzar-Clima {
    $c = Leer-Config
    # La carpeta WM_W se monta en el contenedor: editar WM_W\ciudades.txt en el PC cambia las ciudades en caliente
    $dir = Join-Path $Raiz "WM_W"
    if (-not $c.OPENWEATHER_KEY) { Write-Host "AVISO: lab.env no tiene OPENWEATHER_KEY: solo funcionaran las ciudades SIM:..." -ForegroundColor Yellow }
    Abrir-Ventana "WM_W CLIMA" "wm-clima" "-v `"${dir}:/app/clima`" -e OPENWEATHER_API_KEY=$($c.OPENWEATHER_KEY) -e WM_TOKEN_CLIMA=$($c.WM_TOKEN_CLIMA) $Imagen java -cp 'clases/w' WM_W $($c.API) /app/clima/ciudades.txt"
}

switch ($Accion.ToLower()) {
    "construir" { Construir }
    "ws" {
        if (-not $Id) { throw "Uso: .\wm.ps1 ws WS-01 [ubicacion]" }
        Asegurar-Docker
        $ubi = ($Resto -join " ").Trim()
        if (-not $ubi) { $ubi = "Zona $Id" }   # ubicacion que propondra la opcion R (alta en WM_Registry)
        Lanzar-Monitor $Id $ubi
        Start-Sleep -Seconds 2
        Lanzar-Engine $Id
    }
    "monitor" {
        if (-not $Id) { throw "Uso: .\wm.ps1 monitor WS-01 [ubicacion]" }
        Asegurar-Docker; Lanzar-Monitor $Id ($Resto -join " ")
    }
    "engine" {
        if (-not $Id) { throw "Uso: .\wm.ps1 engine WS-01" }
        Asegurar-Docker; Lanzar-Engine $Id
    }
    "fo" {
        if (-not $Id) { throw "Uso: .\wm.ps1 fo FO-01 [fichero]" }
        Asegurar-Docker; Lanzar-FO $Id ($Resto | Select-Object -First 1)
    }
    "clima" { Asegurar-Docker; Lanzar-Clima }
    "caer" {
        if (-not $Id) { throw "Uso: .\wm.ps1 caer <contenedor>   (ver .\wm.ps1 estado)" }
        docker kill $Id | Out-Null
        Write-Host "Contenedor $Id parado de golpe (crash simulado)." -ForegroundColor Yellow
    }
    "estado" { docker ps --filter "name=wm-" --format "table {{.Names}}\t{{.Status}}" }
    "parar" {
        $ids = docker ps -aq --filter "name=wm-"
        if ($ids) { docker rm -f $ids | Out-Null }
        Write-Host "Contenedores wm-* parados." -ForegroundColor Yellow
    }
    "local" {
        docker compose -f (Join-Path $Raiz "docker-compose.yml") --env-file (Join-Path $Raiz "lab.env") up -d --build
        $pc = (Leer-Config).PUERTO_LOCAL_CENTRAL; if (-not $pc) { $pc = "8080" }
        Write-Host "Parte cloud en local: Front http://localhost:3000 | API http://localhost:8000 | Central host.docker.internal:$pc (TLS) | Registry host.docker.internal:8443 | Kafka host.docker.internal:9092" -ForegroundColor Green
    }
    "panel" { Start-Process (Leer-Config).FRONT }
    default { Get-Content $PSCommandPath -TotalCount 27 | Select-Object -Skip 1 | Out-Host }
}
