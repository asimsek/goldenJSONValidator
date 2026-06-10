# Golden JSON Validator

Validates CMS Golden JSON lumisections and identifies runs that need prescale-based cleanup.

This script uses `brilcalc` to read LS-level HLT prescale indices and `hltConfigFromDB` to map those indices to prescale-column labels. Lumisections outside the allowed columns are written to flagged and cleaned JSON outputs.

## Quick Start

```bash
cmsrel CMSSW_15_0_6
cd CMSSW_15_0_6/src
cmsenv
git clone https://github.com/asimsek/goldenJSONValidator.git
cd goldenJSONValidator
```

```bash
unset FRONTIER_SERVER
unset FRONTIER_PROXY
voms-proxy-init -voms cms
```

```bash
## 2026
python3 goldenJSONValidator.py \
  --golden /eos/user/c/cmsdqm/www/CAF/certification/Collisions26/Cert_Collisions2026_401624_403937_golden.json \
  --allowed allowed_PSColumns.txt \
  --hltpath "HLT_*" \
  --tag 2026 \
  --outdir outputs_2026 \
  -j 8 --force

## 2025
python3 goldenJSONValidator.py \
  --golden /eos/user/c/cmsdqm/www/CAF/certification/Collisions25/Cert_Collisions2025_391658_398903_Golden.json \
  --allowed allowed_PSColumns.txt \
  --hltpath "HLT_*" \
  --tag 2025 \
  --outdir outputs_2025 \
  -j 8 --force

## 2024
python3 goldenJSONValidator.py \
  --golden /eos/user/c/cmsdqm/www/CAF/certification/Collisions24/Cert_Collisions2024_378981_386951_Golden.json \
  --allowed allowed_PSColumns.txt \
  --hltpath "HLT_*" \
  --tag 2024 \
  --outdir outputs_2024 \
  -j 8 --force

## 2023
python3 goldenJSONValidator.py \
  --golden /eos/user/c/cmsdqm/www/CAF/certification/Collisions23/Cert_Collisions2023_366442_370790_Golden.json \
  --allowed allowed_PSColumns.txt \
  --hltpath "HLT_*" \
  --tag 2023 \
  --outdir outputs_2023 \
  -j 8 --force

## 2022
python3 goldenJSONValidator.py \
  --golden /eos/user/c/cmsdqm/www/CAF/certification/Collisions22/Cert_Collisions2022_355100_362760_Golden.json \
  --allowed allowed_PSColumns.txt \
  --hltpath "HLT_*" \
  --tag 2022 \
  --outdir outputs_2022 \
  -j 8 --force
```

> [!TIP]
> `--force`: Regenerate cached `brilcalc` and `hltConfigFromDB` files.

## Useful Options

- `--hltpath "HLT_*"`: safest default; includes all HLT paths.
- `--hltpath "HLT_ZeroBias_v*" --hltpath "HLT_Physics_v*" --hltpath "HLT_PFHT1050_v*"`: faster targeted scan using representative paths; use only if these paths provide enough LS coverage for the runs being checked.
- `-j 8`: number of runs processed in parallel.
- `--verbose`: print per-run commands and diagnostics instead of only the progress bar.
- `--prescale-index-base 1`: try this if prescale labels look shifted by one column.

## Outputs

The CSV includes an `era` column for flagged runs. Era values are resolved from CMSWEB `run_config` using your `X509/VOMS` proxy and cached in the work directory.

> [!NOTE]
> If no valid VOMS proxy is available, the script still runs, but uncached era values are written as `UNKNOWN`.

