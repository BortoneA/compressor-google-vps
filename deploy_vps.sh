#!/usr/bin/env bash
set -e

echo "================================================="
echo " Google Drive Video Compressor Pro - Deploy VPS"
echo "================================================="

if ! command -v docker >/dev/null 2>&1; then
  echo "Instalando Docker..."
  curl -fsSL https://get.docker.com | sh
fi

if [ ! -f ".env" ]; then
  cp .env.example .env
  echo "Arquivo .env criado. Configure WEB_PASSWORD se desejar proteger o painel."
fi

mkdir -p data/temp

docker compose up -d --build

echo ""
echo "Painel rodando 24/7 na porta 8001."
echo "Use 'docker compose logs -f' para acompanhar os logs."
