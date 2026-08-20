#!/usr/bin/env bash
# Downloads the raw source extracts this pipeline ingests.
#
# The PJM Interconnection hourly load data is published by PJM and widely
# mirrored (e.g. on Kaggle: https://www.kaggle.com/datasets/robikscube/hourly-energy-consumption).
# This script pulls the two regions used by this project (PJME, AEP) from
# public GitHub mirrors of that same dataset, so `git clone && bash
# scripts/download_data.sh` reproduces data/raw/ without requiring a
# Kaggle account or API key.
set -euo pipefail

RAW_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/data/raw"
mkdir -p "$RAW_DIR"

echo "Downloading PJME_hourly.csv ..."
curl -sL -o "$RAW_DIR/PJME_hourly.csv" \
  "https://github.com/archd3sai/Hourly-Energy-Consumption-Prediction/raw/refs/heads/master/PJME_hourly.csv"

echo "Downloading AEP_hourly.csv ..."
curl -sL -o "$RAW_DIR/AEP_hourly.csv" \
  "https://github.com/soumilshah1995/Data-Analysis-Over-10-years-of-hourly-energy-consumption-data-from-PJM-in-Megawatts/raw/refs/heads/master/AEP_hourly.csv"

echo "Done. Row counts:"
wc -l "$RAW_DIR"/*.csv
