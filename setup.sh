#!/bin/bash
set -e

echo "1) Instalando pré-requisitos no sistema..."
sudo apt update
sudo apt install -y python3-full python3-venv python3-pip

echo "2) Criando virtualenv (se não existir)..."
if [ ! -d "venv" ]; then
  python3 -m venv venv
fi

echo "3) Garantindo pip no venv e instalando libs Python..."
# Usando o python do venv para garantir o pip
venv/bin/python3 -m pip install --upgrade pip
# Instalando as dependências usando o python do venv diretamente
venv/bin/python3 -m pip install kafka-python psycopg2-binary

echo "4) Instalando dependências Node.js no backend..."
cd backend
npm install
cd ..

echo "✔️  Setup concluído com sucesso!"