# Installation Guide

## 1. System Requirements
* **OS:** Ubuntu 22.04 / 24.04 LTS 또는 Windows 10 / 11
* **Python:** 3.10 이상 권장

## 2. Local Environment Setup
```bash
git clone https://github.com/hetero-ai-profiler/unified-ai-profiler.git
cd unified-ai-profiler

python -m venv .venv
source .venv/bin/activate  # Windows Git Bash: source .venv/Scripts/activate
pip install --upgrade pip
pip install -r requirements.txt
```

## 3. Verifying Installation
```bash
pytest -v tests/
```