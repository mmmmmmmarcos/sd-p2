# Front web (Node.js). En Railway: servicio "front" con RAILWAY_DOCKERFILE_PATH=WM_Front/Dockerfile
# y la variable API_CENTRAL_URL = dominio publico de la Central (p.ej. https://central-production-xxxx.up.railway.app)
FROM node:20-alpine
WORKDIR /app
COPY WM_Front/ ./
ENV PORT=3000 API_CENTRAL_URL=http://localhost:8000
EXPOSE 3000
CMD ["node", "server.js"]
