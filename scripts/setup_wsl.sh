#!/usr/bin/env bash
# Prépare une Ubuntu (WSL2) pour FraudGuard : Python 3.11, Java 17, make.
# Usage (dans Ubuntu) : bash scripts/setup_wsl.sh
set -euo pipefail

sudo apt-get update
sudo apt-get install -y software-properties-common make git curl openjdk-17-jdk-headless

# Python 3.11 : paquet natif sur 22.04/24.04 via le PPA deadsnakes
if ! command -v python3.11 >/dev/null; then
  sudo add-apt-repository -y ppa:deadsnakes/ppa
  sudo apt-get update
fi
sudo apt-get install -y python3.11 python3.11-venv python3.11-dev

JAVA_HOME_PATH="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
if ! grep -q "JAVA_HOME=" ~/.bashrc; then
  echo "export JAVA_HOME=${JAVA_HOME_PATH}" >> ~/.bashrc
fi

echo "OK : $(python3.11 --version), Java : $(java -version 2>&1 | head -1)"
echo "JAVA_HOME=${JAVA_HOME_PATH} (ajouté à ~/.bashrc, ouvrir un nouveau shell)"
