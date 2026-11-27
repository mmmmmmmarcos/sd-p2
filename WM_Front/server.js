/*
 * WM_Front: aplicacion web publica (Release 2) con el panel de monitorizacion de WM_Central.
 *
 * Servidor Node.js SIN dependencias: sirve la pagina (public/) y un /config.js con la URL de API_Central.
 * Toda la informacion la obtiene el navegador haciendo peticiones REST a API_Central (CORS abierto).
 *
 *   node server.js                     -> http://localhost:3000
 *   Variables: PORT (3000), API_CENTRAL_URL (http://localhost:8000)
 */
const http = require("http");
const fs = require("fs");
const path = require("path");

const PUERTO = Number(process.env.PORT) || 3000;
const API = (process.env.API_CENTRAL_URL || "http://localhost:8000").replace(/\/+$/, "");
const PUBLICO = path.join(__dirname, "public");
const TIPOS = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".ico": "image/x-icon",
};

http.createServer((req, res) => {
  const ruta = decodeURIComponent(new URL(req.url, "http://x").pathname);
  if (ruta === "/config.js") {
    res.writeHead(200, { "Content-Type": TIPOS[".js"], "Cache-Control": "no-store" });
    return res.end(`window.API_CENTRAL = ${JSON.stringify(API)};\n`);
  }
  const fichero = path.normalize(path.join(PUBLICO, ruta === "/" ? "index.html" : ruta));
  if (!fichero.startsWith(PUBLICO)) {          // nada de ../ fuera de public/
    res.writeHead(403);
    return res.end("Prohibido");
  }
  fs.readFile(fichero, (err, datos) => {
    if (err) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      return res.end("No encontrado");
    }
    res.writeHead(200, { "Content-Type": TIPOS[path.extname(fichero)] || "application/octet-stream", "Cache-Control": "no-store" });
    res.end(datos);
  });
}).listen(PUERTO, () => {
  console.log(`[WM_Front] Panel web en http://localhost:${PUERTO}  ->  API_Central: ${API}`);
});
