#!/usr/bin/env python3
import argparse
import csv
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path


def use_color(stream):
    """Return true when ANSI colors should be used for this stream."""
    return stream.isatty() and "NO_COLOR" not in os.environ


def style(text, code, stream=None):
    """Apply ANSI style when the target stream supports it."""
    stream = stream if stream is not None else sys.stdout
    if not use_color(stream):
        return str(text)
    return f"\033[{code}m{text}\033[0m"


def bold(text, stream=None):
    return style(text, "1", stream)


def bright_cyan(text, stream=None):
    return style(text, "96", stream)


def bright_green(text, stream=None):
    return style(text, "92", stream)


def bright_magenta(text, stream=None):
    return style(text, "95", stream)


def bright_yellow(text, stream=None):
    return style(text, "93", stream)


def dim(text, stream=None):
    return style(text, "2", stream)


# -----------------------------
# Small text/JSON helper methods
# -----------------------------

def read_allowed_columns(path):
    """Read allowed prescale-column names from a txt file."""
    allowed = set()
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            allowed.add(line)
    return allowed


def read_golden_json(path):
    """Read a CMS Golden JSON and return {run: [(first_ls, last_ls), ...]}."""
    with open(path) as f:
        raw = json.load(f)

    golden = {}
    for run_str, ranges in raw.items():
        run = int(run_str)
        golden[run] = [(int(a), int(b)) for a, b in ranges]
    return golden


def expand_ranges(ranges):
    """Expand [(a,b), ...] into a sorted set of LS integers."""
    out = set()
    for a, b in ranges:
        out.update(range(int(a), int(b) + 1))
    return out


def compress_ls_values(ls_values):
    """Compress sorted LS values into contiguous [(first,last), ...] ranges."""
    values = sorted(set(int(x) for x in ls_values))
    if not values:
        return []

    ranges = []
    start = prev = values[0]
    for x in values[1:]:
        if x == prev + 1:
            prev = x
        else:
            ranges.append((start, prev))
            start = prev = x
    ranges.append((start, prev))
    return ranges


def write_json_mask(path, run_to_ls):
    """Write {run: [[first,last], ...]} JSON from {run: set(ls)}."""
    out = {}
    for run in sorted(run_to_ls):
        ranges = compress_ls_values(run_to_ls[run])
        if ranges:
            out[str(run)] = [[a, b] for a, b in ranges]

    with open(path, "w") as f:
        json.dump(out, f, indent=2, sort_keys=True)
        f.write("\n")


def ls_range_to_text(first_ls, last_ls):
    """Format one LS or an LS interval for CSV readability."""
    return str(first_ls) if first_ls == last_ls else f"{first_ls}-{last_ls}"

def build_output_paths(tag, outdir, csv_path=None, flagged_json_path=None, cleaned_path=None, workdir=None):
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)

    paths = {
        "csv": Path(csv_path) if csv_path else outdir / f"{tag}_flagged_prescale_columns.csv",
        "flagged_json": Path(flagged_json_path) if flagged_json_path else outdir / f"{tag}_flagged_prescale_columns.json",
        "cleaned": Path(cleaned_path) if cleaned_path else outdir / f"{tag}_cleaned_golden.json",
        "workdir": Path(workdir) if workdir else outdir / f".{tag}_prescale_check_cache",
    }
    paths["era_cache"] = paths["workdir"] / "run_era_cache.json"

    return paths

def safe_filename_token(text):
    """Make an HLT-path pattern safe to use inside a cache filename."""
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", text).strip("_") or "hltpath"


def add_log(log, message):
    """Append to a per-run log buffer, or print immediately in serial contexts."""
    if log is None:
        print(message)
    else:
        log.append(message)


def format_duration(seconds):
    """Format elapsed/remaining seconds as compact human-readable text."""
    seconds = max(0, int(seconds))
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours:d}:{minutes:02d}:{secs:02d}"
    return f"{minutes:d}:{secs:02d}"


def print_startup_summary(
    n_runs,
    total_input_ls,
    n_allowed,
    hltpaths,
    index_base,
    tag,
    outdir,
    output_paths,
    jobs,
):
    """Print a compact, organized run configuration summary."""
    label_width = 20

    def row(label, value):
        print(f"  {bright_cyan(label.ljust(label_width))} {value}")

    print()
    print(f"{bold(bright_green('Golden JSON Validator'))}")
    print(dim("=" * 72))
    print(bold("Input"))
    row("Runs", n_runs)
    row("Lumisections", total_input_ls)
    row("Allowed columns", n_allowed)
    row("HLT path pattern", ", ".join(hltpaths))
    row("Prescale index base", index_base)
    print()
    print(bold("Execution"))
    row("Parallel jobs", jobs)
    row("Output tag", bright_magenta(tag))
    row("Output directory", outdir)
    print()
    print(bold("Outputs"))
    row("CSV", output_paths["csv"])
    row("Flagged JSON", output_paths["flagged_json"])
    row("Cleaned JSON", output_paths["cleaned"])
    row("Cache directory", output_paths["workdir"])
    print(dim("=" * 72))
    print()


class ProgressBar:
    """Single-line progress display for run-level parallel processing."""

    def __init__(self, total_runs, total_ls, jobs, stream=None):
        self.total_runs = max(0, int(total_runs))
        self.total_ls = max(0, int(total_ls))
        self.jobs = max(1, int(jobs))
        self.stream = stream if stream is not None else sys.stderr
        self.start_time = time.time()
        self.completed_runs = 0
        self.completed_ls = 0
        self.flagged_ls = 0
        self.failed_runs = 0
        self.last_run = None
        self.last_status = "starting"
        self.last_line_len = 0
        self.interactive = self.stream.isatty()

    def _bar_width(self):
        columns = shutil.get_terminal_size((120, 20)).columns
        return max(16, min(36, columns - 92))

    def _line(self):
        elapsed = time.time() - self.start_time
        frac = (self.completed_runs / self.total_runs) if self.total_runs else 1.0
        width = self._bar_width()
        filled = int(round(width * frac))
        bar = bright_green("#" * filled, self.stream) + dim("-" * (width - filled), self.stream)
        percent = 100.0 * frac
        rate = self.completed_runs / elapsed if elapsed > 0 else 0.0
        remaining_runs = max(0, self.total_runs - self.completed_runs)
        eta = remaining_runs / rate if rate > 0 else 0
        last = f"{self.last_run} {self.last_status}" if self.last_run is not None else self.last_status
        return (
            f"{bold('Runs', self.stream)} [{bar}] "
            f"{self.completed_runs}/{self.total_runs} {percent:5.1f}% | "
            f"{bright_cyan('LS', self.stream)} {self.completed_ls}/{self.total_ls} | "
            f"{bright_yellow('flagged', self.stream)} {self.flagged_ls} | "
            f"{bright_yellow('failed', self.stream)} {self.failed_runs} | "
            f"jobs {self.jobs} | elapsed {format_duration(elapsed)} | "
            f"ETA {format_duration(eta)} | last {last}"
        )

    def render(self):
        line = self._line()
        if not self.interactive:
            self.stream.write(line + "\n")
            self.stream.flush()
            return
        padding = " " * max(0, self.last_line_len - len(line))
        self.stream.write("\r" + line + padding)
        self.stream.flush()
        self.last_line_len = len(line)

    def clear(self):
        if not self.interactive:
            return
        if self.last_line_len:
            self.stream.write("\r" + " " * self.last_line_len + "\r")
            self.stream.flush()
            self.last_line_len = 0

    def update(self, result):
        self.completed_runs += 1
        self.completed_ls += result.get("n_golden_ls", 0)
        self.flagged_ls += len(result.get("flagged_records", []))
        if not result.get("ok", False):
            self.failed_runs += 1
        self.last_run = result.get("run")
        self.last_status = "failed" if not result.get("ok", False) else "ok"
        self.render()

    def finish(self):
        if self.interactive:
            self.render()
            self.stream.write("\n")
        elif self.total_runs == 0:
            self.render()
        self.stream.flush()


# -----------------------------
# Shell-command helper method
# -----------------------------

def run_command(cmd, cwd=None, stdout_path=None, dry_run=False, log=None):
    """Run an external command and raise a clear error if it fails."""
    add_log(log, "[cmd] " + " ".join(shlex.quote(x) for x in cmd))

    if dry_run:
        return ""

    if stdout_path is not None:
        with open(stdout_path, "w") as out:
            proc = subprocess.run(
                cmd,
                cwd=cwd,
                stdout=out,
                stderr=subprocess.PIPE,
                text=True,
            )
        stdout = ""
    else:
        proc = subprocess.run(
            cmd,
            cwd=cwd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        stdout = proc.stdout

    if proc.returncode != 0:
        raise RuntimeError(
            "Command failed with exit code {}:\n{}\nSTDERR:\n{}".format(
                proc.returncode,
                " ".join(shlex.quote(x) for x in cmd),
                proc.stderr,
            )
        )

    return stdout


# ------------------------------------------
# brilcalc CSV parsing: run/LS -> prescale idx
# ------------------------------------------

def normalize_header_cell(x):
    """Normalize a CSV header cell to make matching robust."""
    x = x.strip().lstrip("#").strip().lower()
    return re.sub(r"[^a-z0-9]+", "", x)


def find_column(header, candidates, contains_any=None):
    """Find a column by normalized exact candidates or substring matches."""
    norm = [normalize_header_cell(x) for x in header]

    for cand in candidates:
        cand_norm = normalize_header_cell(cand)
        for i, cell in enumerate(norm):
            if cell == cand_norm:
                return i

    if contains_any:
        for i, cell in enumerate(norm):
            if any(s in cell for s in contains_any):
                return i

    return None


def parse_ls_range(value):
    """Parse LS values like '10', '10:20', '10-20', or '[10,20]'."""
    s = str(value).strip()
    s = s.replace("[", "").replace("]", "").replace(" ", "")

    if ":" in s:
        a, b = s.split(":", 1)
        return int(a), int(b)

    if "-" in s:
        a, b = s.split("-", 1)
        return int(a), int(b)

    return int(s), int(s)


def parse_brilcalc_prescale_csv(csv_path, log=None):
    """Parse brilcalc trg --prescale CSV output."""
    rows = []
    with open(csv_path, newline="") as f:
        reader = csv.reader(f)
        for row in reader:
            if not row:
                continue
            if len(row) == 1 and not row[0].strip():
                continue
            rows.append(row)

    header = None
    data_start = None

    # Find the first plausible header row.
    for i, row in enumerate(rows):
        joined = ",".join(row).lower()
        if "presc" in joined and ("ls" in joined or "cmsls" in joined):
            header = row
            data_start = i + 1
            break

    if header is None:
        raise RuntimeError(
            f"Could not find a brilcalc CSV header with LS and prescale index in {csv_path}"
        )

    ls_col = find_column(
        header,
        candidates=["ls", "cmsls", "cms ls", "lumisection", "lumisection_number"],
        contains_any=["cmsls", "lumisection"],
    )
    pidx_col = find_column(
        header,
        candidates=[
            "prescidx",
            "prescaleidx",
            "prescale index",
            "prescale_index",
            "hlt prescale index",
        ],
        contains_any=["prescidx", "prescaleidx", "prescaleindex"],
    )

    if ls_col is None or pidx_col is None:
        raise RuntimeError(
            "Could not identify LS or prescale-index columns in brilcalc CSV header:\n"
            + ",".join(header)
        )

    ls_to_pidx = {}

    # Fill LS -> prescale index.
    for row in rows[data_start:]:
        if not row or row[0].strip().startswith("#"):
            continue
        if len(row) <= max(ls_col, pidx_col):
            continue

        try:
            first_ls, last_ls = parse_ls_range(row[ls_col])
            pidx = int(str(row[pidx_col]).strip())
        except Exception:
            continue

        for ls in range(first_ls, last_ls + 1):
            old = ls_to_pidx.get(ls)
            if old is not None and old != pidx:
                add_log(
                    log,
                    f"[warning] Conflicting prescale index for LS {ls}: "
                    f"{old} vs {pidx}; keeping {old}"
                )
                continue
            ls_to_pidx[ls] = pidx

    return ls_to_pidx



def fill_prescale_index_forward(change_points, golden_ls):
    """
    Convert sparse brilcalc prescidx change points into full LS coverage.

    brilcalc often reports only the LS where the prescale index changes.
    Example:
      LS 1   -> prescidx 5
      LS 138 -> prescidx 20

    This means:
      LS 1-137 use prescidx 5
      LS >=138 use prescidx 20
    until another change point appears.

    This function fills only the LS values present in the Golden JSON.
    """
    if not change_points or not golden_ls:
        return {}

    sorted_changes = sorted((int(ls), int(pidx)) for ls, pidx in change_points.items())
    golden_sorted = sorted(int(ls) for ls in golden_ls)

    filled = {}
    i = 0
    current_pidx = None

    for ls in golden_sorted:
        # Move through all change points that occurred at or before this LS.
        while i < len(sorted_changes) and sorted_changes[i][0] <= ls:
            current_pidx = sorted_changes[i][1]
            i += 1

        # If the first available change point is after the first Golden LS,
        # we cannot safely infer earlier LS.
        if current_pidx is not None:
            filled[ls] = current_pidx

    return filled


def run_brilcalc_for_run(run, hltpath, workdir, force=False, dry_run=False, log=None):
    """Run brilcalc for one run and return the CSV file path."""
    out_csv = workdir / f"brilcalc_trg_prescale_run{run}_{safe_filename_token(hltpath)}.csv"

    if out_csv.exists() and not force:
        return out_csv

    cmd = [
        "brilcalc",
        "trg",
        "--prescale",
        "--hltpath",
        hltpath,
        "-r",
        str(run),
        "--output-style",
        "csv",
        "-o",
        str(out_csv),
    ]

    try:
        run_command(cmd, dry_run=dry_run, log=log)
    except RuntimeError:
        # Some brilcalc installations may not support -o consistently.
        # Fall back to capturing stdout.
        cmd_no_o = [
            "brilcalc",
            "trg",
            "--prescale",
            "--hltpath",
            hltpath,
            "-r",
            str(run),
            "--output-style",
            "csv",
        ]
        stdout = run_command(cmd_no_o, dry_run=dry_run, log=log)
        if not dry_run:
            out_csv.write_text(stdout)

    return out_csv


# ------------------------------------------------
# HLT config parsing: prescale idx -> column label
# ------------------------------------------------

def extract_balanced_parentheses(text, start_pos):
    """Extract text inside balanced parentheses starting at first '(' after start_pos."""
    open_pos = text.find("(", start_pos)
    if open_pos < 0:
        return ""

    depth = 0
    for i in range(open_pos, len(text)):
        ch = text[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[open_pos + 1 : i]
    return ""


def extract_prescale_labels_from_hlt_config(config_path):
    """Extract lvl1Labels from hltConfigFromDB python output."""
    text = Path(config_path).read_text(errors="replace")

    m = re.search(r"\blvl1Labels\b", text)
    if not m:
        preview = text[:800].replace("\n", " ")
        raise RuntimeError(
            f"Could not find 'lvl1Labels' in HLT config file: {config_path}. "
            "If this file was cached from a failed/partial hltConfigFromDB call, rerun with --force "
            "or delete the cache directory. First 800 chars: "
            + preview
        )

    block = extract_balanced_parentheses(text, m.end())
    labels = re.findall(r"""['\"]([^'\"]+)['\"]""", block)

    if not labels:
        raise RuntimeError(
            f"Found lvl1Labels but could not extract quoted labels from: {config_path}"
        )

    return labels


def run_hltconfig_for_run(run, workdir, force=False, dry_run=False, log=None):
    """Run hltConfigFromDB for one run and return the config file path."""
    out_py = workdir / f"hlt_config_run{run}.py"

    if out_py.exists() and not force:
        return out_py

    cmd = [
        "hltConfigFromDB",
        "--runNumber",
        str(run),
        "--format",
        "python",
        "--cff",
    ]

    run_command(cmd, stdout_path=out_py, dry_run=dry_run, log=log)
    return out_py


def normalize_acq_era(era):
    """Convert CMSWEB acq_era values like Run2024E to compact 2024E."""
    era = str(era or "").strip()
    if era.startswith("Run") and len(era) >= 8:
        return era[3:]
    return era or "UNKNOWN"


def find_x509_proxy():
    """Find the X509 proxy file needed by cmsweb.cern.ch."""
    env_proxy = os.environ.get("X509_USER_PROXY", "").strip()
    if env_proxy and Path(env_proxy).is_file():
        return env_proxy

    try:
        proc = subprocess.run(
            ["voms-proxy-info", "-path"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=15,
        )
    except Exception:
        return None

    proxy = proc.stdout.strip()
    if proc.returncode == 0 and proxy and Path(proxy).is_file():
        return proxy
    return None


def fetch_run_era_from_cmsweb(run, proxy):
    """Fetch one run's acquisition era from T0 WMA data service."""
    url = f"https://cmsweb.cern.ch/t0wmadatasvc/prod/run_config?run={int(run)}"
    cmd = [
        "curl",
        "-sS",
        "--fail",
        "--cert",
        proxy,
        "--key",
        proxy,
        "--connect-timeout",
        "20",
        "--max-time",
        "60",
        url,
    ]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or f"curl failed with exit code {proc.returncode}")

    payload = json.loads(proc.stdout)
    rows = payload.get("result", [])
    if not rows:
        return "UNKNOWN"
    return normalize_acq_era(rows[0].get("acq_era", "UNKNOWN"))


def load_era_cache(path):
    """Load cached run -> era values."""
    if not path.exists():
        return {}
    try:
        with open(path) as f:
            raw = json.load(f)
    except Exception:
        return {}
    return {int(run): normalize_acq_era(era) for run, era in raw.items()}


def write_era_cache(path, era_map):
    """Write cached run -> era values."""
    path.parent.mkdir(parents=True, exist_ok=True)
    out = {str(run): era for run, era in sorted(era_map.items())}
    with open(path, "w") as f:
        json.dump(out, f, indent=2, sort_keys=True)
        f.write("\n")


def resolve_flagged_run_eras(flagged_runs, cache_path, force=False, jobs=1, verbose=False):
    """Resolve acquisition eras for flagged runs through CMSWEB, with caching."""
    flagged_runs = sorted(set(int(run) for run in flagged_runs))
    if not flagged_runs:
        return {}

    era_map = {} if force else load_era_cache(cache_path)
    missing_runs = [run for run in flagged_runs if run not in era_map]
    cache_updated = False

    if missing_runs:
        print(
            f"Resolving acquisition eras for {len(missing_runs)} flagged run(s) "
            f"via cmsweb.cern.ch..."
        )
        proxy = find_x509_proxy()
        if not proxy:
            print(
                "[warning] No X509 proxy found. Era column will be UNKNOWN for uncached flagged runs. "
                "Run voms-proxy-init -voms cms and rerun if you need eras.",
                file=sys.stderr,
            )
        else:
            def fetch_one(run):
                try:
                    return run, fetch_run_era_from_cmsweb(run, proxy), None
                except Exception as exc:
                    return run, "UNKNOWN", str(exc)

            max_workers = max(1, min(int(jobs), len(missing_runs)))
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = [executor.submit(fetch_one, run) for run in missing_runs]
                for future in as_completed(futures):
                    run, era, error = future.result()
                    if error:
                        print(f"[warning] Could not fetch acquisition era for run {run}: {error}", file=sys.stderr)
                    else:
                        if era != "UNKNOWN":
                            era_map[run] = era
                            cache_updated = True
                        if verbose:
                            print(f"  run {run}: era {era}")

        if cache_updated:
            write_era_cache(cache_path, era_map)

    return {run: era_map.get(run, "UNKNOWN") for run in flagged_runs}


def prescale_index_to_label(pidx, labels, index_base):
    """Map prescale index to label"""
    idx = pidx - index_base
    if 0 <= idx < len(labels):
        return labels[idx]
    return None


# -----------------------------
# CSV output helper
# -----------------------------

def group_records_for_csv(records):
    """
    Group flagged LS records by run, prescale index, prescale label, and reason,
    then compress contiguous LS into ranges.
    """
    grouped = defaultdict(list)

    for rec in records:
        key = (
            rec["run"],
            rec.get("era", "UNKNOWN"),
            rec.get("prescale_index", ""),
            rec.get("prescale_column_name", ""),
            rec.get("reason", ""),
        )
        grouped[key].append(rec["ls"])

    rows = []
    for (run, era, pidx, label, reason), ls_values in grouped.items():
        for first_ls, last_ls in compress_ls_values(ls_values):
            rows.append(
                {
                    "run": run,
                    "era": era,
                    "ls_range": ls_range_to_text(first_ls, last_ls),
                    "first_ls": first_ls,
                    "last_ls": last_ls,
                    "n_ls": last_ls - first_ls + 1,
                    "prescale_index": pidx,
                    "prescale_column_name": label,
                    "reason": reason,
                }
            )

    rows.sort(key=lambda r: (int(r["run"]), int(r["first_ls"]), str(r["prescale_column_name"])))
    return rows


def write_flagged_csv(path, records):
    """Write grouped flagged LS ranges to CSV."""
    fieldnames = [
        "run",
        "era",
        "ls_range",
        "n_ls",
        "prescale_index",
        "prescale_column_name",
    ]

    rows = group_records_for_csv(records)

    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    return len(rows)


def process_run(
    irun,
    n_runs,
    run,
    golden_ranges,
    allowed,
    hltpaths,
    workdir,
    force=False,
    dry_run=False,
    index_base=0,
):
    """Process one run and return logs plus output records."""
    golden_ls = expand_ranges(golden_ranges)
    logs = [f"\n[{irun}/{n_runs}] Run {run}: {len(golden_ls)} LS in Golden JSON"]
    flagged_records = []
    flagged_ls = set()
    cleaned_ls = set()

    try:
        # Get LS -> prescale index from brilcalc.
        # Multiple HLT path patterns can be merged because prescidx is a
        # global HLT prescale-column index for the lumisection.
        ls_to_pidx = {}
        for hltpath in hltpaths:
            bril_csv = run_brilcalc_for_run(
                run=run,
                hltpath=hltpath,
                workdir=workdir,
                force=force,
                dry_run=dry_run,
                log=logs,
            )

            if dry_run:
                continue

            this_map = parse_brilcalc_prescale_csv(bril_csv, log=logs)
            logs.append(f"  brilcalc prescidx change points from {hltpath}: {len(this_map)}")

            for ls, pidx in this_map.items():
                if ls in ls_to_pidx and ls_to_pidx[ls] != pidx:
                    logs.append(
                        f"  [warning] Conflicting prescale index for run {run}, change-point LS {ls}: "
                        f"{ls_to_pidx[ls]} vs {pidx}; keeping {ls_to_pidx[ls]}"
                    )
                    continue
                ls_to_pidx[ls] = pidx

        if dry_run:
            return {
                "run": run,
                "ok": True,
                "n_golden_ls": len(golden_ls),
                "logs": logs,
                "flagged_records": flagged_records,
                "flagged_ls": flagged_ls,
                "cleaned_ls": cleaned_ls,
            }

        # brilcalc usually gives sparse prescale-index change points.
        # Fill each index forward until the next change point.
        change_points = dict(ls_to_pidx)
        ls_to_pidx = fill_prescale_index_forward(change_points, golden_ls)

        n_covered_in_golden = len(set(ls_to_pidx).intersection(golden_ls))
        logs.append(f"  merged brilcalc change points: {len(change_points)}")
        logs.append(
            f"  filled prescidx coverage in Golden JSON: "
            f"{n_covered_in_golden}/{len(golden_ls)} LS"
        )
        if n_covered_in_golden < len(golden_ls):
            first_golden = min(golden_ls) if golden_ls else None
            first_change = min(change_points) if change_points else None
            logs.append(
                "  [warning] Some Golden JSON LS still have no filled prescidx. "
                "This usually means the first brilcalc change point is after the first Golden LS "
                f"(first Golden LS={first_golden}, first change point={first_change}), "
                "or brilcalc returned no usable prescidx rows."
            )

        # Get prescale index -> label from the HLT menu.
        hlt_cfg = run_hltconfig_for_run(
            run=run,
            workdir=workdir,
            force=force,
            dry_run=dry_run,
            log=logs,
        )
        labels = extract_prescale_labels_from_hlt_config(hlt_cfg)
        logs.append(f"  HLT prescale labels found: {len(labels)}")

    except Exception as e:
        logs.append(f"  [error] Failed to process run {run}: {e}")
        # If a run cannot be checked, flag all its LS conservatively.
        for ls in sorted(golden_ls):
            flagged_records.append(
                {
                    "run": run,
                    "ls": ls,
                    "prescale_index": "",
                    "prescale_column_name": "UNKNOWN",
                    "reason": "RUN_CHECK_FAILED",
                }
            )
            flagged_ls.add(ls)
        return {
            "run": run,
            "ok": False,
            "n_golden_ls": len(golden_ls),
            "logs": logs,
            "flagged_records": flagged_records,
            "flagged_ls": flagged_ls,
            "cleaned_ls": cleaned_ls,
        }

    # Compare each Golden JSON LS with the allowed prescale-column names.
    for ls in sorted(golden_ls):
        pidx = ls_to_pidx.get(ls)

        if pidx is None:
            flagged_records.append(
                {
                    "run": run,
                    "ls": ls,
                    "prescale_index": "",
                    "prescale_column_name": "UNKNOWN",
                    "reason": "MISSING_BRILCALC_PRESCALE_INDEX",
                }
            )
            flagged_ls.add(ls)
            continue

        label = prescale_index_to_label(pidx, labels, index_base)

        if label is None:
            flagged_records.append(
                {
                    "run": run,
                    "ls": ls,
                    "prescale_index": pidx,
                    "prescale_column_name": "UNKNOWN",
                    "reason": "PRESCALE_INDEX_NOT_IN_HLT_MENU",
                }
            )
            flagged_ls.add(ls)
            continue

        if label not in allowed:
            flagged_records.append(
                {
                    "run": run,
                    "ls": ls,
                    "prescale_index": pidx,
                    "prescale_column_name": label,
                    "reason": "DISALLOWED_PRESCALE_COLUMN",
                }
            )
            flagged_ls.add(ls)
            continue

        cleaned_ls.add(ls)

    return {
        "run": run,
        "ok": True,
        "n_golden_ls": len(golden_ls),
        "logs": logs,
        "flagged_records": flagged_records,
        "flagged_ls": flagged_ls,
        "cleaned_ls": cleaned_ls,
    }


def collect_run_result(result, flagged_records, flagged_mask, cleaned_mask):
    """Merge one run result into the global output collections."""
    run = result["run"]
    flagged_records.extend(result["flagged_records"])
    if result["flagged_ls"]:
        flagged_mask[run].update(result["flagged_ls"])
    if result["cleaned_ls"]:
        cleaned_mask[run].update(result["cleaned_ls"])


# -----------------------------
# Main comparison logic
# -----------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Check Golden JSON LS against allowed HLT prescale-column names using brilcalc + hltConfigFromDB."
    )

    parser.add_argument("--golden", required=True, help="Input CMS Golden JSON file.")
    parser.add_argument("--allowed", required=True, help="Allowed prescale-column txt file.")
    parser.add_argument("--tag", default="prescale_check", help="tag for output file name")
    parser.add_argument("--hltpath", action="append", default=None, help=("HLT path pattern used by brilcalc to expose prescale index. "))

    parser.add_argument("--outdir", default=".", help="Directory where tag-based output files and the cache directory are written.")
    parser.add_argument("--workdir", default=None, help="Optional explicit cache directory for brilcalc CSV and HLT config dumps.")
    parser.add_argument("--prescale-index-base", choices=["0", "1"], default="0", help="Use 0 if brilcalc prescidx maps directly to labels[0].")

    parser.add_argument("--csv", default=None, help="Optional explicit CSV filename. Overrides the tag-based CSV name.")
    parser.add_argument("--cleaned", default=None, help="Optional explicit cleaned Golden JSON filename. Overrides the tag-based name.")
    parser.add_argument("--flagged-json", default=None, help="Optional explicit flagged LS JSON filename. Overrides the tag-based name.")

    parser.add_argument("--force", action="store_true", help="Regenerate cached brilcalc/HLT config files.")
    parser.add_argument("--dry-run", action="store_true", help="Print commands without running them.")
    parser.add_argument("--verbose", action="store_true", help="Print per-run command and diagnostic details.")
    parser.add_argument("-j", type=int, default=8, dest="jobs", help="Number of runs to process in parallel. Default: 8.")

    args = parser.parse_args()

    # Build all output/cache names from one user-defined tag.
    output_paths = build_output_paths(
        tag=args.tag,
        outdir=args.outdir,
        csv_path=args.csv,
        flagged_json_path=args.flagged_json,
        cleaned_path=args.cleaned,
        workdir=args.workdir,
    )

    allowed = read_allowed_columns(args.allowed)
    golden = read_golden_json(args.golden)
    workdir = output_paths["workdir"]
    workdir.mkdir(parents=True, exist_ok=True)
    index_base = int(args.prescale_index_base)
    if args.jobs < 1:
        raise ValueError("-j must be at least 1")

    # Use HLT_* by default because a low-rate path like HLT_Mu50_v*
    # does not necessarily appear in every lumisection in brilcalc output.
    hltpaths = args.hltpath if args.hltpath else ["HLT_*"]

    total_input_ls = sum(len(expand_ranges(ranges)) for ranges in golden.values())

    print_startup_summary(
        n_runs=len(golden),
        total_input_ls=total_input_ls,
        n_allowed=len(allowed),
        hltpaths=hltpaths,
        index_base=index_base,
        tag=args.tag,
        outdir=Path(args.outdir),
        output_paths=output_paths,
        jobs=args.jobs,
    )
    sys.stdout.flush()

    flagged_records = []
    flagged_mask = defaultdict(set)
    cleaned_mask = defaultdict(set)

    run_items = [(irun, run, golden[run]) for irun, run in enumerate(sorted(golden), start=1)]
    progress = ProgressBar(total_runs=len(run_items), total_ls=total_input_ls, jobs=args.jobs)
    progress.render()

    def handle_result(result):
        if args.verbose or args.dry_run or not result.get("ok", False):
            if progress.interactive:
                progress.update(result)
                progress.clear()
                print("\n".join(result["logs"]), file=sys.stderr)
                progress.render()
            else:
                print("\n".join(result["logs"]), file=sys.stderr)
                progress.update(result)
        else:
            progress.update(result)
        collect_run_result(result, flagged_records, flagged_mask, cleaned_mask)

    if args.jobs == 1:
        for irun, run, golden_ranges in run_items:
            result = process_run(
                irun=irun,
                n_runs=len(run_items),
                run=run,
                golden_ranges=golden_ranges,
                allowed=allowed,
                hltpaths=hltpaths,
                workdir=workdir,
                force=args.force,
                dry_run=args.dry_run,
                index_base=index_base,
            )
            handle_result(result)
    else:
        with ThreadPoolExecutor(max_workers=args.jobs) as executor:
            futures = [
                executor.submit(
                    process_run,
                    irun=irun,
                    n_runs=len(run_items),
                    run=run,
                    golden_ranges=golden_ranges,
                    allowed=allowed,
                    hltpaths=hltpaths,
                    workdir=workdir,
                    force=args.force,
                    dry_run=args.dry_run,
                    index_base=index_base,
                )
                for irun, run, golden_ranges in run_items
            ]

            for future in as_completed(futures):
                result = future.result()
                handle_result(result)

    progress.finish()

    if args.dry_run:
        print("\nDry run complete. No output files written.")
        return 0

    flagged_runs = sorted(flagged_mask)
    era_map = resolve_flagged_run_eras(
        flagged_runs=flagged_runs,
        cache_path=output_paths["era_cache"],
        force=args.force,
        jobs=args.jobs,
        verbose=args.verbose,
    )
    for record in flagged_records:
        record["era"] = era_map.get(int(record["run"]), "UNKNOWN")

    # Write all tag-based output files.
    n_csv_rows = write_flagged_csv(output_paths["csv"], flagged_records)
    write_json_mask(output_paths["flagged_json"], flagged_mask)
    write_json_mask(output_paths["cleaned"], cleaned_mask)

    print("\nSummary")
    print("-------")
    print(f"Flagged LS: {len(flagged_records)}")
    print(f"Flagged grouped CSV rows: {n_csv_rows}")
    print(f"Wrote CSV: {output_paths['csv']}")
    print(f"Wrote flagged JSON: {output_paths['flagged_json']}")
    print(f"Wrote cleaned Golden JSON: {output_paths['cleaned']}")

    return 0


if __name__ == "__main__":
    sys.exit(main())

