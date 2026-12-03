# ตัวกลาง RetroPocket สำหรับโฮสต์แบบ container (Back4app Containers ฯลฯ)
FROM node:22-alpine
WORKDIR /app
COPY relay.js package.json ./
ENV PORT=8080 TRUST_PROXY=1
EXPOSE 8080
CMD ["node", "relay.js"]
