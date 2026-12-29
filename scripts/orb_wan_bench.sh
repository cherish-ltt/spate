#!/usr/bin/env bash
set -euo pipefail

# OrbStack Debian 13 isolated WAN netem + 0ms loopback-limit benchmark harness for spate-udp.
# - Runs inside isolated Linux network namespaces (veth pair, MTU 1500, tc netem / tbf).
# - Supports legacy --mode matrix|single, --mode loopback-limit, and unified --profile quick|standard.
# - Supports dual-slot compact JSON rotation (--rotate DIR, standard profile only) and
#   Markdown diff rendering (--render-md PREV LATEST).
# - Zero pollution: traps EXIT/INT/TERM to always remove temporary netns & qdiscs.
# - If invoked on macOS, transparently dispatches into OrbStack VM via `orb -m <machine>`.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

ORB_MACHINE="${ORB_MACHINE:-debian13}"
PROFILE=""
MODE="matrix"
ROUNDS=3
ROUNDS_SET=0
TIMEOUT_SECS=90
DURATION_SECS="5"
FIXED_BYTES=""
CHUNK_BYTES=65536
CONNS=1
GLOBAL_BUFFER_MB=""
SINGLE_RTT=100
SINGLE_LOSS=5
SINGLE_LOSS_CORR=0
SINGLE_LOSS_DIR="data"
JITTER_MS="0"
REORDER_PCT="0"
FORCE_TBF=0
ALLOW_FRAG=0
RATE_MBPS=100
QUEUE_LIMIT=10000
QUEUE_LIMIT_SET=0
MSG_ITERS=0
MSG_MODE="cold"
JSON_OUT=""
COMPACT_JSON=0
MD_OUT=""
COMPARE_JSON=""
ROTATE_DIR=""
RENDER_PREV=""
RENDER_LATEST=""

ORIG_ARGS=("$@")

usage() {
    cat <<'EOF'
Usage: scripts/orb_wan_bench.sh [options]

Execution Modes & Profiles:
  --profile quick|standard     Run unified orthogonal WAN + 0ms benchmark profile
                                 quick    : ~2-3 min PR smoke subset (1 round, --rotate forbidden)
                                 standard : full 4-layer WAN + 0ms limit matrix (3 rounds, SHA-256)
  --mode matrix|single|loopback-limit
                               Legacy 12-scenario matrix (default), single scenario, or 0ms limit
  --render-md PREV LATEST      Offline render dual-version Markdown diff from two JSON reports

Scenario & Probe Options:
  --rounds N                   Repetitions per scenario (default: 3; quick profile defaults to 1)
  --duration-secs S            Sustained send duration per round in seconds (default: 5)
  --bytes N                    Use fixed payload bytes instead of --duration-secs
  --chunk-bytes N              Write chunk size in bytes (default: 65536)
  --conns N                    Concurrent connections (default: 1)
  --global-buffer-mb N         Override EndpointConfig::global_buffer_bytes in MiB
  --rate-mbps N                Symmetric rate cap in Mbps; 0 disables rate cap (default: 100)
  --queue-limit N              tc netem packet queue limit (default: 10000)
  --timeout-secs S             Hard per-round timeout in seconds (default: 90)
  --rtt MS                     RTT in ms for --mode single (default: 100)
  --loss PCT                   Loss percentage for --mode single (supports decimals, e.g. 0.1)
  --loss-corr PCT              Loss correlation percentage for bursty loss (default: 0)
  --loss-dir data|bidir        Loss direction for --mode single (default: data)
  --jitter-ms MS               Symmetric per-direction normal jitter in ms (default: 0)
  --reorder-pct PCT            Forward-direction packet reorder percentage (default: 0)
  --force-tbf                  Force root TBF (latency 20ms) + child netem even at 0 jitter/reorder
  --allow-frag                 Do not drop IPv4 fragments on ingress
  --msg-iters N                Single-process short-message iterations (default: 0, disabled)
  --msg-mode cold|warm_same|warm_new
                               Short-message connection/stream mode (default: cold)

Output & Rotation Options:
  --json-out PATH              Write JSON report to PATH
  --compact-json               Omit raw per-round arrays (meta + aggregate + summary only, <30KB)
  --md-out PATH                Write Markdown summary table to PATH
  --compare PATH               Compare results against a baseline JSON file
  --rotate DIR                 Rotate DIR/{previous,latest}.json (ONLY allowed with --profile standard)
  --machine NAME               OrbStack VM name when invoked from macOS (default: debian13)
  -h, --help                   Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --profile) PROFILE="$2"; shift 2 ;;
        --mode) MODE="$2"; shift 2 ;;
        --rounds) ROUNDS="$2"; ROUNDS_SET=1; shift 2 ;;
        --duration-secs) DURATION_SECS="$2"; shift 2 ;;
        --bytes) FIXED_BYTES="$2"; shift 2 ;;
        --chunk-bytes) CHUNK_BYTES="$2"; shift 2 ;;
        --conns) CONNS="$2"; shift 2 ;;
        --global-buffer-mb) GLOBAL_BUFFER_MB="$2"; shift 2 ;;
        --rate-mbps) RATE_MBPS="$2"; shift 2 ;;
        --queue-limit) QUEUE_LIMIT="$2"; QUEUE_LIMIT_SET=1; shift 2 ;;
        --timeout-secs) TIMEOUT_SECS="$2"; shift 2 ;;
        --rtt) SINGLE_RTT="$2"; shift 2 ;;
        --loss) SINGLE_LOSS="$2"; shift 2 ;;
        --loss-corr) SINGLE_LOSS_CORR="$2"; shift 2 ;;
        --loss-dir) SINGLE_LOSS_DIR="$2"; shift 2 ;;
        --jitter-ms) JITTER_MS="$2"; shift 2 ;;
        --reorder-pct) REORDER_PCT="$2"; shift 2 ;;
        --force-tbf) FORCE_TBF=1; shift ;;
        --allow-frag) ALLOW_FRAG=1; shift ;;
        --msg-iters) MSG_ITERS="$2"; shift 2 ;;
        --msg-mode) MSG_MODE="$2"; shift 2 ;;
        --json-out) JSON_OUT="$2"; shift 2 ;;
        --compact-json) COMPACT_JSON=1; shift ;;
        --md-out) MD_OUT="$2"; shift 2 ;;
        --compare) COMPARE_JSON="$2"; shift 2 ;;
        --rotate) ROTATE_DIR="$2"; COMPACT_JSON=1; shift 2 ;;
        --render-md) RENDER_PREV="$2"; RENDER_LATEST="$3"; shift 3 ;;
        --machine) ORB_MACHINE="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done

# Validate --profile value early (before any remote dispatch).
if [[ -n "${PROFILE}" && "${PROFILE}" != "quick" && "${PROFILE}" != "standard" ]]; then
    echo "Error: invalid --profile '${PROFILE}' (expected quick or standard)" >&2
    exit 2
fi

# Enforce rotation gate: only --profile standard may rotate dual-slot baseline files.
if [[ -n "${ROTATE_DIR}" && "${PROFILE}" != "standard" ]]; then
    echo "Error: --rotate is only permitted with --profile standard (got profile='${PROFILE:-none}', mode='${MODE}')." >&2
    exit 2
fi

render_dual_markdown() {
    local prev_json="$1"
    local latest_json="$2"
    local out_md="$3"
    python3 - "${prev_json}" "${latest_json}" "${out_md}" <<'PY'
import json, sys
from collections import defaultdict

prev_path, latest_path, md_out = sys.argv[1:]
prev_doc = json.load(open(prev_path, encoding="utf-8")) if prev_path else None
latest_doc = json.load(open(latest_path, encoding="utf-8"))

prev_by_id = {}
prev_by_label = {}
def norm_entry(raw):
    # Normalize both full summary entries and compact (<30KB) summary entries into a uniform view.
    if "scenario_id" in raw:
        return raw
    sid = raw["id"]
    parts = sid.split("|")
    suite = parts[0] if parts else "default"
    topo = parts[1] if len(parts) > 1 else ""
    rate = int(parts[2][1:]) if len(parts) > 2 and parts[2].startswith("r") else 0
    conns = 1
    for p in parts:
        if p.startswith("c") and p[1:].isdigit():
            conns = int(p[1:])
    gp = raw.get("gp", [0.0, 0.0, 0.0])
    rt = raw.get("rt", [0.0, None])
    wr = raw.get("wr", [0.0, 0.0])
    cpu = raw.get("cpu", [0.0, 0.0, 0.0, 0.0])
    rss = raw.get("rss", [0.0, 0.0])
    jfi = raw.get("jfi", [1.0, gp[0]])
    out = {
        "scenario_id": sid,
        "suite": suite,
        "scenario": raw.get("sc", sid),
        "topology": topo,
        "rate_mbps": rate,
        "conns": conns,
        "goodput_mib_s_median": gp[0],
        "goodput_mib_s_min": gp[1],
        "goodput_mib_s_max": gp[2],
        "goodput_mbps_median": round(gp[0] * 8.388608, 2),
        "retransmission_rate_pct_median": rt[0],
        "retx_vs_loss_ratio": rt[1],
        "wire_overhead_ratio_median": wr[0],
        "bidir_wire_overhead_ratio_median": wr[1],
        "client_bidir_kpps_median": raw.get("kp", 0.0),
        "client_cpu_pct_median": cpu[0],
        "server_cpu_pct_median": cpu[1],
        "client_cpu_ms_per_mib_median": cpu[2],
        "server_cpu_ms_per_mib_median": cpu[3],
        "delta_rtt_ms": raw.get("drtt", 0.0),
        "jain_fairness_index_median": jfi[0],
        "min_conn_goodput_mib_s_median": jfi[1],
        "client_vm_hwm_mib_max": rss[0],
        "server_vm_hwm_mib_max": rss[1],
        "spurious_retransmissions_median": raw.get("sp", 0),
    }
    if "lat" in raw:
        lat = raw["lat"]
        out["msg_iters"] = lat[0]
        out["p50_ms"] = lat[1]
        out["p95_ms"] = lat[2]
        out["max_ms"] = lat[3]
    return out

if prev_doc:
    for raw in prev_doc.get("summary", []):
        s = norm_entry(raw)
        sid = s.get("scenario_id")
        if sid:
            prev_by_id[sid] = s
        prev_by_label[(s.get("suite", ""), s.get("scenario", ""))] = s

def fmt_delta(cur, base, higher_is_better=True, is_pp=False):
    if base is None:
        return "新增"
    if base == "SCHEMA_CHANGED":
        return "口径变更"
    if is_pp:
        return f"{cur - base:+.2f}pp"
    if base <= 0:
        return "N/A"
    pct = (cur - base) / base * 100.0
    return f"{pct:+.1f}%"

def lookup_prev(s):
    if not prev_doc:
        return None
    sid = s.get("scenario_id")
    if sid and sid in prev_by_id:
        p = prev_by_id[sid]
        if p.get("topology") == s.get("topology"):
            return p
        return "SCHEMA_CHANGED"
    lbl = (s.get("suite", ""), s.get("scenario", ""))
    if lbl in prev_by_label:
        return "SCHEMA_CHANGED"
    return None

def render_meta(doc, label):
    m = doc.get("meta", {})
    return (
        f"| {label} | `{m.get('git_sha', 'unknown')}` | {m.get('started_at', '—')} | "
        f"`{m.get('kernel', '—')}` | `{m.get('rustc', '—')}` | `{m.get('profile') or m.get('mode', '—')}` |"
    )

lines = []
lm = latest_doc.get("meta", {})
la = latest_doc.get("aggregate", {})
lines.append(
    f"### Spate 基准测试双版本对照（Latest: `{lm.get('git_sha', 'unknown')}`"
    + (f" vs Previous: `{prev_doc.get('meta', {}).get('git_sha', 'unknown')}`" if prev_doc else "")
    + "）"
)
lines.append("")
lines.append("| 槽位 | Git SHA | 时间 (UTC) | 内核 | Rust | 模式 |")
lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
if prev_doc:
    lines.append(render_meta(prev_doc, "**Previous**"))
lines.append(render_meta(latest_doc, "**Latest**"))
lines.append("")

if la.get("full_geomean_goodput_mib_s", 0) > 0:
    agg_line = (
        f"- **全矩阵几何平均有效吞吐 (`full_geomean_goodput_mib_s`)**："
        f"**{la['full_geomean_goodput_mib_s']:.3f} MiB/s**"
    )
    if prev_doc and prev_doc.get("aggregate", {}).get("full_geomean_goodput_mib_s", 0) > 0:
        b = prev_doc["aggregate"]["full_geomean_goodput_mib_s"]
        agg_line += f"（vs Previous: `{(la['full_geomean_goodput_mib_s'] - b) / b * 100.0:+.2f}%`）"
    lines.append(agg_line)

if la.get("legacy_12_geomean_goodput_mib_s", 0) > 0:
    l12 = la["legacy_12_geomean_goodput_mib_s"]
    l12_line = f"- **原 12 档兼容几何平均 (`legacy_12_geomean_goodput_mib_s`)**：**{l12:.3f} MiB/s**"
    if prev_doc:
        pb = prev_doc.get("aggregate", {}).get("legacy_12_geomean_goodput_mib_s") or prev_doc.get("aggregate", {}).get("geomean_goodput_mib_s")
        if pb and pb > 0:
            l12_line += f"（vs Previous: `{(l12 - pb) / pb * 100.0:+.2f}%`）"
    lines.append(l12_line)
lines.append("")

suites = defaultdict(list)
suite_order = []
for raw in latest_doc.get("summary", []):
    s = norm_entry(raw)
    su = s.get("suite", "default")
    if su not in suites:
        suite_order.append(su)
    suites[su].append(s)

for su in suite_order:
    items = suites[su]
    lines.append(f"#### `{su}` ({len(items)} 档)")
    lines.append("")
    if any(x.get("msg_iters", 0) > 0 for x in items):
        lines.append("| 场景 | 迭代 | P50 (ms) | P95 (ms) | Max (ms) | 重传率 | RSS (C/S MiB) | P50 vs Prev |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for s in items:
            p = lookup_prev(s)
            if p == "SCHEMA_CHANGED":
                d_p50 = "口径变更"
            elif p is None:
                d_p50 = "新增"
            else:
                d_p50 = fmt_delta(s["p50_ms"], p.get("p50_ms"), higher_is_better=False)
            lines.append(
                f"| `{s['scenario']}` | {s['msg_iters']} | **{s['p50_ms']:.2f}** | {s['p95_ms']:.2f} | "
                f"{s['max_ms']:.2f} | {s['retransmission_rate_pct_median']:.2f}% | "
                f"{s['client_vm_hwm_mib_max']:.1f} / {s['server_vm_hwm_mib_max']:.1f} | {d_p50} |"
            )
    else:
        lines.append(
            "| 场景 | 拓扑 / 速率 | Goodput 中位数 (min–max) | 折合 Mbps | 重传率 (倍数) | "
            "双向 `wire/app` | 双向 `kpps` | CPU (C/S %) | `ΔRTT` | JFI / 最慢流 | RSS (C/S) | 吞吐 vs Prev | 重传 vs Prev |"
        )
        lines.append("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for s in items:
            p = lookup_prev(s)
            if p == "SCHEMA_CHANGED":
                dg, dr = "口径变更", "口径变更"
            elif p is None:
                dg, dr = "新增", "新增"
            else:
                dg = fmt_delta(s["goodput_mib_s_median"], p.get("goodput_mib_s_median"))
                dr = fmt_delta(s["retransmission_rate_pct_median"], p.get("retransmission_rate_pct_median"), is_pp=True)
            ratio_str = f"{s['retx_vs_loss_ratio']:.2f}x" if s.get("retx_vs_loss_ratio") is not None else "N/A"
            rate_str = f"{s['rate_mbps']}M" if s["rate_mbps"] > 0 else "unlim"
            jfi_str = f"{s['jain_fairness_index_median']:.3f} / {s['min_conn_goodput_mib_s_median']:.2f}" if s.get("conns", 1) > 1 else "1.000 / —"
            lines.append(
                f"| `{s['scenario']}` | `{s['topology']}` / {rate_str} | "
                f"**{s['goodput_mib_s_median']:.3f} MiB/s** ({s['goodput_mib_s_min']:.3f}–{s['goodput_mib_s_max']:.3f}) | "
                f"{s['goodput_mbps_median']:.2f} | {s['retransmission_rate_pct_median']:.2f}% ({ratio_str}) | "
                f"{s['bidir_wire_overhead_ratio_median']:.3f}x | {s['client_bidir_kpps_median']:.1f} | "
                f"{s['client_cpu_pct_median']:.0f}% / {s['server_cpu_pct_median']:.0f}% | "
                f"{s['delta_rtt_ms']:+.1f}ms | {jfi_str} | "
                f"{s['client_vm_hwm_mib_max']:.1f}/{s['server_vm_hwm_mib_max']:.1f} MiB | {dg} | {dr} |"
            )
    lines.append("")

md_text = "\n".join(lines) + "\n"
if md_out:
    with open(md_out, "w", encoding="utf-8") as f:
        f.write(md_text)
print(md_text)
PY
}

# Offline Markdown diff renderer: runs locally without touching OrbStack or netns.
if [[ -n "${RENDER_PREV}" || -n "${RENDER_LATEST}" ]]; then
    if [[ ! -f "${RENDER_LATEST}" ]]; then
        echo "Error: --render-md latest JSON not found: ${RENDER_LATEST}" >&2
        exit 2
    fi
    if [[ -n "${RENDER_PREV}" && "${RENDER_PREV}" != "none" && ! -f "${RENDER_PREV}" ]]; then
        echo "Error: --render-md previous JSON not found: ${RENDER_PREV}" >&2
        exit 2
    fi
    prev_arg="${RENDER_PREV}"
    if [[ "${prev_arg}" == "none" ]]; then
        prev_arg=""
    fi
    render_dual_markdown "${prev_arg}" "${RENDER_LATEST}" "${MD_OUT}"
    exit 0
fi

# Dispatch to OrbStack Linux VM when invoked on macOS host.
if [[ "$(uname -s)" != "Linux" ]]; then
    if ! command -v orb >/dev/null 2>&1; then
        echo "Error: must run on Linux or macOS with OrbStack CLI ('orb')." >&2
        exit 1
    fi
    VM_REPO="/mnt/mac${REPO_ROOT}"
    REWRITTEN_ARGS=()
    i=0
    while [[ $i -lt ${#ORIG_ARGS[@]} ]]; do
        arg="${ORIG_ARGS[$i]}"
        case "$arg" in
            --json-out|--md-out|--compare|--rotate)
                val="${ORIG_ARGS[$((i + 1))]}"
                if [[ "$val" != /* ]]; then
                    val="${PWD}/${val}"
                fi
                REWRITTEN_ARGS+=("$arg" "/mnt/mac${val}")
                i=$((i + 2))
                ;;
            *)
                REWRITTEN_ARGS+=("$arg")
                i=$((i + 1))
                ;;
        esac
    done
    exec orb -m "${ORB_MACHINE}" bash -lc 'export SPATE_FEC_MODE="$1"; shift; cd "$1" && shift && exec bash scripts/orb_wan_bench.sh "$@"' -- "${SPATE_FEC_MODE:-}" "${VM_REPO}" "${REWRITTEN_ARGS[@]}"
fi

# Scale queue limit for legacy single/matrix high-rate runs if not explicitly passed.
if [[ -z "${PROFILE}" && "${QUEUE_LIMIT_SET}" -eq 0 && "${RATE_MBPS}" -gt 100 ]]; then
    QUEUE_LIMIT=$(( RATE_MBPS * 100 ))
    if [[ "${QUEUE_LIMIT}" -lt 50000 ]]; then
        QUEUE_LIMIT=50000
    fi
fi

if [[ "${PROFILE}" == "quick" && "${ROUNDS_SET}" -eq 0 ]]; then
    ROUNDS=1
fi

export PATH="/usr/sbin:/sbin:${HOME}/.cargo/bin:${PATH}"

for bin in ip tc sudo cargo python3; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        echo "Error: required tool '$bin' not found in PATH." >&2
        exit 1
    fi
done

TAG="$(printf '%05d' $(( $$ % 100000 )))"
NS_C="spate_wan_c_${TAG}"
NS_S="spate_wan_s_${TAG}"
VETH_C="vwc${TAG}"
VETH_S="vws${TAG}"
IP_C="10.200.99.1"
IP_S="10.200.99.2"
WORKDIR="$(mktemp -d "/tmp/spate_wan_bench_${TAG}_XXXXXX")"
SERVER_PID=""
CURRENT_TOPOLOGY="netem_rate"

cleanup() {
    if [[ -n "${SERVER_PID}" ]]; then
        sudo kill "${SERVER_PID}" 2>/dev/null || true
        wait "${SERVER_PID}" 2>/dev/null || true
        SERVER_PID=""
    fi
    sudo ip netns del "${NS_C}" 2>/dev/null || true
    sudo ip netns del "${NS_S}" 2>/dev/null || true
    sudo ip link del "${VETH_C}" 2>/dev/null || true
    rm -rf "${WORKDIR}"
}
trap cleanup EXIT INT TERM

# Build release binary in VM-local target dir for fast compile & zero repo pollution.
TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/spate-wan-bench-target}"
echo "[wan-bench] Building --release --example wan_netem_bench (CARGO_TARGET_DIR=${TARGET_DIR})..." >&2
CARGO_TARGET_DIR="${TARGET_DIR}" cargo build --release --example wan_netem_bench --manifest-path "${REPO_ROOT}/Cargo.toml" >&2
BIN_PATH="${TARGET_DIR}/release/examples/wan_netem_bench"
if [[ ! -x "${BIN_PATH}" ]]; then
    echo "Error: compiled binary not found at ${BIN_PATH}" >&2
    exit 1
fi

setup_netns() {
    sudo ip netns del "${NS_C}" 2>/dev/null || true
    sudo ip netns del "${NS_S}" 2>/dev/null || true
    sudo ip netns add "${NS_C}"
    sudo ip netns add "${NS_S}"
    sudo ip link add "${VETH_C}" type veth peer name "${VETH_S}"
    sudo ip link set "${VETH_C}" netns "${NS_C}"
    sudo ip link set "${VETH_S}" netns "${NS_S}"

    sudo ip -n "${NS_C}" link set lo up
    sudo ip -n "${NS_S}" link set lo up
    sudo ip -n "${NS_C}" link set "${VETH_C}" mtu 1500 up
    sudo ip -n "${NS_S}" link set "${VETH_S}" mtu 1500 up
    sudo ip -n "${NS_C}" addr add "${IP_C}/24" dev "${VETH_C}"
    sudo ip -n "${NS_S}" addr add "${IP_S}/24" dev "${VETH_S}"

    # Disable virtual offloads if ethtool is available to guarantee strict 1500B MTU framing.
    if command -v ethtool >/dev/null 2>&1; then
        sudo ip netns exec "${NS_C}" ethtool -K "${VETH_C}" gso off tso off gro off 2>/dev/null || true
        sudo ip netns exec "${NS_S}" ethtool -K "${VETH_S}" gso off tso off gro off 2>/dev/null || true
    fi

    # Install permanent static ARP entries so the first UDP packet never pays an extra ARP RTT.
    local mac_c mac_s
    mac_c="$(sudo ip -n "${NS_C}" link show "${VETH_C}" | awk '/link\/ether/ {print $2}')"
    mac_s="$(sudo ip -n "${NS_S}" link show "${VETH_S}" | awk '/link\/ether/ {print $2}')"
    sudo ip -n "${NS_C}" neigh replace "${IP_S}" lladdr "${mac_s}" nud permanent dev "${VETH_C}"
    sudo ip -n "${NS_S}" neigh replace "${IP_C}" lladdr "${mac_c}" nud permanent dev "${VETH_S}"

    # Enforce true 1500B Internet MTU by silently dropping IPv4 fragments (MF=1) on peer ingress.
    if [[ "${ALLOW_FRAG}" -eq 0 ]]; then
        sudo ip netns exec "${NS_C}" tc qdisc add dev "${VETH_C}" clsact
        sudo ip netns exec "${NS_S}" tc qdisc add dev "${VETH_S}" clsact
        sudo ip netns exec "${NS_C}" tc filter add dev "${VETH_C}" ingress protocol ip prio 1 u32 match u16 0x2000 0x2000 at 6 action drop
        sudo ip netns exec "${NS_S}" tc filter add dev "${VETH_S}" ingress protocol ip prio 1 u32 match u16 0x2000 0x2000 at 6 action drop
    fi
}

is_pos_float() {
    python3 -c "import sys; sys.exit(0 if float('${1}') > 0 else 1)"
}

apply_netem() {
    local rtt_ms="$1"
    local loss_pct="$2"
    local loss_corr="$3"
    local loss_dir="$4"
    local rate_mbps="$5"
    local queue_limit="$6"
    local jitter_ms="$7"
    local reorder_pct="$8"
    local force_tbf="$9"

    local has_delay=0
    local has_loss=0
    local has_loss_corr=0
    local has_jitter=0
    local has_reorder=0
    if [[ "${rtt_ms}" -gt 0 ]]; then has_delay=1; fi
    if is_pos_float "${loss_pct}"; then has_loss=1; fi
    if is_pos_float "${loss_corr}"; then has_loss_corr=1; fi
    if is_pos_float "${jitter_ms}"; then has_jitter=1; fi
    if is_pos_float "${reorder_pct}"; then has_reorder=1; fi

    sudo ip netns exec "${NS_C}" tc qdisc del dev "${VETH_C}" root 2>/dev/null || true
    sudo ip netns exec "${NS_S}" tc qdisc del dev "${VETH_S}" root 2>/dev/null || true

    # Pure 0ms / 0% loss / unlimited veth: do not attach any root qdisc.
    if [[ "${has_delay}" -eq 0 && "${has_loss}" -eq 0 && "${rate_mbps}" == "0" && "${has_jitter}" -eq 0 && "${has_reorder}" -eq 0 ]]; then
        CURRENT_TOPOLOGY="veth_raw"
        return
    fi

    local fwd_delay_args=()
    local rev_delay_args=()
    if [[ "${has_delay}" -eq 1 ]]; then
        local half_rtt
        half_rtt="$(python3 -c "print(f'{${rtt_ms}/2:.1f}'.rstrip('0').rstrip('.'))")"
        fwd_delay_args=(delay "${half_rtt}ms")
        rev_delay_args=(delay "${half_rtt}ms")
        if [[ "${has_jitter}" -eq 1 ]]; then
            fwd_delay_args+=("${jitter_ms}ms" distribution normal)
            rev_delay_args+=("${jitter_ms}ms" distribution normal)
        fi
        if [[ "${has_reorder}" -eq 1 ]]; then
            fwd_delay_args+=(reorder "${reorder_pct}%")
        fi
    fi

    local fwd_loss_args=()
    local rev_loss_args=()
    if [[ "${has_loss}" -eq 1 ]]; then
        if [[ "${has_loss_corr}" -eq 1 ]]; then
            fwd_loss_args=(loss "${loss_pct}%" "${loss_corr}%")
            if [[ "${loss_dir}" == "bidir" ]]; then
                rev_loss_args=(loss "${loss_pct}%" "${loss_corr}%")
            fi
        else
            fwd_loss_args=(loss "${loss_pct}%")
            if [[ "${loss_dir}" == "bidir" ]]; then
                rev_loss_args=(loss "${loss_pct}%")
            fi
        fi
    fi

    # When jitter, reorder, or explicit --force-tbf is enabled alongside a rate cap,
    # attach TBF (latency 20ms to avoid ~160ms double-buffering) as root and netem as child.
    if [[ ( "${has_jitter}" -eq 1 || "${has_reorder}" -eq 1 || "${force_tbf}" -eq 1 ) && "${rate_mbps}" != "0" ]]; then
        CURRENT_TOPOLOGY="tbf_netem"
        local tbf_burst="128kb"
        if [[ "${rate_mbps}" -ge 500 ]]; then
            tbf_burst="512kb"
        fi
        sudo ip netns exec "${NS_C}" tc qdisc add dev "${VETH_C}" root handle 1: tbf \
            rate "${rate_mbps}mbit" burst "${tbf_burst}" latency 20ms
        sudo ip netns exec "${NS_C}" tc qdisc add dev "${VETH_C}" parent 1:1 handle 10: netem \
            "${fwd_delay_args[@]}" "${fwd_loss_args[@]}" limit "${queue_limit}"
        sudo ip netns exec "${NS_S}" tc qdisc add dev "${VETH_S}" root handle 1: tbf \
            rate "${rate_mbps}mbit" burst "${tbf_burst}" latency 20ms
        sudo ip netns exec "${NS_S}" tc qdisc add dev "${VETH_S}" parent 1:1 handle 10: netem \
            "${rev_delay_args[@]}" "${rev_loss_args[@]}" limit "${queue_limit}"
        return
    fi

    local rate_args=()
    if [[ "${rate_mbps}" != "0" ]]; then
        CURRENT_TOPOLOGY="netem_rate"
        rate_args=(rate "${rate_mbps}mbit")
    else
        CURRENT_TOPOLOGY="netem_unlimited"
    fi

    if [[ ${#fwd_delay_args[@]} -gt 0 || ${#fwd_loss_args[@]} -gt 0 || ${#rate_args[@]} -gt 0 ]]; then
        sudo ip netns exec "${NS_C}" tc qdisc replace dev "${VETH_C}" root netem \
            "${fwd_delay_args[@]}" "${fwd_loss_args[@]}" "${rate_args[@]}" limit "${queue_limit}"
    fi
    if [[ ${#rev_delay_args[@]} -gt 0 || ${#rev_loss_args[@]} -gt 0 || ${#rate_args[@]} -gt 0 ]]; then
        sudo ip netns exec "${NS_S}" tc qdisc replace dev "${VETH_S}" root netem \
            "${rev_delay_args[@]}" "${rev_loss_args[@]}" "${rate_args[@]}" limit "${queue_limit}"
    fi
}

run_one_round() {
    local suite="$1"
    local rtt_ms="$2"
    local loss_pct="$3"
    local loss_corr="$4"
    local loss_dir="$5"
    local rate_mbps="$6"
    local queue_limit="$7"
    local jitter_ms="$8"
    local reorder_pct="$9"
    local load_kind="${10}"
    local load_val="${11}"
    local conns="${12}"
    local msg_iters="${13}"
    local msg_mode="${14}"
    local round="${15}"

    # Convert fractional loss_pct (e.g. 0.1) to integer basis points so Bash arithmetic never crashes.
    local loss_bp
    loss_bp="$(python3 -c "print(int(round(float('${loss_pct}') * 100)))")"
    local seed=$(( 0x5A170000 + rtt_ms * 1000 + loss_bp * 10 + conns * 7 + round ))

    local safe_tag="${suite}_${rtt_ms}_${loss_bp}_${loss_dir}_${rate_mbps}_${conns}_${round}"
    local srv_out="${WORKDIR}/srv_${safe_tag}.log"
    local cli_out="${WORKDIR}/cli_${safe_tag}.log"
    local cert_der="${WORKDIR}/cert_${safe_tag}.der"
    rm -f "${srv_out}" "${cli_out}" "${cert_der}"

    local srv_extra=(--tls-cert-out "${cert_der}")
    local cli_extra=(--tls-cert-in "${cert_der}")
    if [[ -n "${GLOBAL_BUFFER_MB}" ]]; then
        srv_extra+=(--global-buffer-mb "${GLOBAL_BUFFER_MB}")
        cli_extra+=(--global-buffer-mb "${GLOBAL_BUFFER_MB}")
    fi
    if [[ "${msg_iters}" -gt 0 ]]; then
        srv_extra+=(--bytes "${load_val}" --msg-iters "${msg_iters}" --msg-mode "${msg_mode}")
        cli_extra+=(--bytes "${load_val}" --msg-iters "${msg_iters}" --msg-mode "${msg_mode}")
    else
        if [[ "${load_kind}" == "bytes" ]]; then
            cli_extra+=(--bytes "${load_val}")
        else
            cli_extra+=(--duration-secs "${load_val}")
        fi
        cli_extra+=(--chunk-bytes "${CHUNK_BYTES}")
    fi

    sudo env "SPATE_FEC_MODE=${SPATE_FEC_MODE:-}" ip netns exec "${NS_S}" "${BIN_PATH}" server \
        --bind "${IP_S}:0" \
        --conns "${conns}" \
        --timeout-secs "${TIMEOUT_SECS}" \
        "${srv_extra[@]}" \
        >"${srv_out}" 2>&1 &
    SERVER_PID=$!

    local ready_addr=""
    local waited=0
    while [[ ${waited} -lt 60 ]]; do
        if [[ -s "${srv_out}" ]] && grep -q '^READY ' "${srv_out}"; then
            ready_addr="$(awk '/^READY / {print $2; exit}' "${srv_out}")"
            break
        fi
        if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
            echo "Server exited prematurely:" >&2
            cat "${srv_out}" >&2
            return 1
        fi
        sleep 0.05
        waited=$((waited + 1))
    done

    if [[ -z "${ready_addr}" ]]; then
        echo "Server did not become READY in time:" >&2
        cat "${srv_out}" >&2
        return 1
    fi

    local cli_rc=0
    sudo env "SPATE_FEC_MODE=${SPATE_FEC_MODE:-}" ip netns exec "${NS_C}" "${BIN_PATH}" client \
        --connect "${ready_addr}" \
        --conns "${conns}" \
        --seed "${seed}" \
        --timeout-secs "${TIMEOUT_SECS}" \
        "${cli_extra[@]}" \
        >"${cli_out}" 2>&1 || cli_rc=$?

    local srv_rc=0
    wait "${SERVER_PID}" || srv_rc=$?
    SERVER_PID=""

    if [[ ${cli_rc} -ne 0 || ${srv_rc} -ne 0 ]]; then
        echo "Round failed (suite=${suite} rtt=${rtt_ms}ms loss=${loss_pct}% dir=${loss_dir} conns=${conns} round=${round} cli_rc=${cli_rc} srv_rc=${srv_rc})" >&2
        echo "--- client log ---" >&2
        cat "${cli_out}" >&2
        echo "--- server log ---" >&2
        cat "${srv_out}" >&2
        return 1
    fi

    local cli_json srv_json
    cli_json="$(awk '/^CLIENT_JSON / {sub(/^CLIENT_JSON /, ""); print; exit}' "${cli_out}")"
    srv_json="$(awk '/^SERVER_JSON / {sub(/^SERVER_JSON /, ""); print; exit}' "${srv_out}")"

    if [[ -z "${cli_json}" || -z "${srv_json}" ]]; then
        echo "Missing JSON output for round ${round}" >&2
        cat "${cli_out}" >&2
        cat "${srv_out}" >&2
        return 1
    fi

    python3 - \
        "${suite}" "${CURRENT_TOPOLOGY}" "${rtt_ms}" "${loss_pct}" "${loss_corr}" "${loss_dir}" \
        "${rate_mbps}" "${queue_limit}" "${jitter_ms}" "${reorder_pct}" "${load_kind}" "${load_val}" \
        "${conns}" "${msg_iters}" "${msg_mode}" "${round}" "${cli_json}" "${srv_json}" \
        >> "${WORKDIR}/raw_rounds.jsonl" <<'PY'
import json, sys
(
    suite, topology, rtt_ms, loss_pct, loss_corr, loss_dir,
    rate_mbps, queue_limit, jitter_ms, reorder_pct, load_kind, load_val,
    conns, msg_iters, msg_mode, round_idx, cli_raw, srv_raw,
) = sys.argv[1:]
cli = json.loads(cli_raw)
srv = json.loads(srv_raw)
assert cli["sha256"] == srv["sha256"], f"SHA-256 mismatch: {cli['sha256']} != {srv['sha256']}"
assert cli["app_bytes"] == srv["app_bytes"], f"Byte count mismatch: {cli['app_bytes']} != {srv['app_bytes']}"
rec = {
    "suite": suite,
    "topology": topology,
    "rtt_ms": int(rtt_ms),
    "loss_pct": float(loss_pct),
    "loss_corr_pct": float(loss_corr),
    "loss_dir": loss_dir,
    "rate_mbps": int(rate_mbps),
    "queue_limit": int(queue_limit),
    "jitter_ms": float(jitter_ms),
    "reorder_pct": float(reorder_pct),
    "load_kind": load_kind,
    "load_val": load_val,
    "conns": int(conns),
    "msg_iters": int(msg_iters),
    "msg_mode": msg_mode,
    "round": int(round_idx),
    "client": cli,
    "server": srv,
}
print(json.dumps(rec))
PY
}

# Build scenario list:
# "suite rtt_ms loss_pct loss_corr loss_dir rate_mbps queue_limit jitter_ms reorder_pct force_tbf load_kind load_val conns msg_iters msg_mode rounds"
SCENARIOS=()

add_sc() {
    SCENARIOS+=("$*")
}

if [[ "${PROFILE}" == "standard" ]]; then
    # Layer A: Core WAN steady-state matrix (26 scenarios, 100Mbps, MTU 1500B, limit=10000, 0 jitter)
    for loss in 0 1 10; do
        add_sc layer_a_wan 10 "${loss}" 0 data 100 10000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    done
    for loss in 0 1 10; do
        add_sc layer_a_wan 50 "${loss}" 0 data 100 10000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    done
    for loss in 0 0.1 1 5 10 20; do
        add_sc layer_a_wan 100 "${loss}" 0 data 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"
    done
    for loss in 0 0.1 1 5 10 20; do
        add_sc layer_a_wan 200 "${loss}" 0 data 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"
    done
    for loss in 0 1 10 20; do
        add_sc layer_a_wan 300 "${loss}" 0 data 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"
    done
    # Layer A bidir controls (4 scenarios, aligned with legacy 12)
    add_sc layer_a_wan 100 5  0 bidir 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_a_wan 100 20 0 bidir 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_a_wan 200 5  0 bidir 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_a_wan 200 10 0 bidir 100 10000 0 0 0 dur 5 1 0 none "${ROUNDS}"

    # Layer B1: Short-message cold/warm latency (1KB / 4KB / 64KB, 100ms & 200ms x 0%/5%, N=20)
    for sz in 1024 4096 65536; do
        for rtt in 100 200; do
            for loss in 0 5; do
                for mm in cold warm_same warm_new; do
                    add_sc layer_b1_short_msg "${rtt}" "${loss}" 0 data 100 10000 0 0 0 bytes "${sz}" 1 20 "${mm}" 1
                done
            done
        done
    done

    # Layer B2: Window ramp & large payloads (1MiB & 16MiB @ 100Mbps; 64MiB @ 500Mbps)
    for sz in 1048576 16777216; do
        for loss in 0 1 5 10; do
            add_sc layer_b2_payload 100 "${loss}" 0 data 100 10000 0 0 0 bytes "${sz}" 1 0 none "${ROUNDS}"
        done
    done
    for rtt in 100 200; do
        for loss in 0 5; do
            add_sc layer_b2_payload "${rtt}" "${loss}" 0 data 500 50000 0 0 0 bytes 67108864 1 0 none "${ROUNDS}"
        done
    done

    # Layer C1: Jitter (normal), pure reorder, bursty loss + same-topology TBF zero-impairment control
    add_sc layer_c1_impairment 100 0 0  data 100 10000 0  0  1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 50  0 0  data 100 10000 5  0  1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 100 0 0  data 100 10000 10 0  1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 100 1 0  data 100 10000 10 0  1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 200 0 0  data 100 10000 20 0  1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 100 0 0  data 100 10000 0  5  1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 100 0 0  data 100 10000 0  15 1 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 100 5 25 data 100 10000 0  0  0 dur 5 1 0 none "${ROUNDS}"

    # Layer C2: Shallow queue / BDP bottleneck (100ms / 0%)
    add_sc layer_c2_shallow_queue 100 0 0 data 100 850  0 0 0 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c2_shallow_queue 100 0 0 data 100 250  0 0 0 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c2_shallow_queue 100 0 0 data 100 150  0 0 0 dur 5 1 0 none "${ROUNDS}"
    add_sc layer_c2_shallow_queue 100 0 0 data 500 2000 0 0 0 dur 5 1 0 none "${ROUNDS}"

    # Layer C3: Multi-connection concurrency & Jain's fairness (500Mbps / 100ms / 1%)
    for nc in 1 4 8; do
        add_sc layer_c3_multiconn 100 1 0 data 500 50000 0 0 0 dur 5 "${nc}" 0 none "${ROUNDS}"
    done

    # Layer D: Non-primary 0ms RTT / 0 jitter loopback-limit (veth MTU 1500, unlimited rate, 3s x 3)
    for loss in 0 0.1 1 5 10 20; do
        add_sc layer_d_loopback_limit 0 "${loss}" 0 data 0 100000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    done
    for loss in 0 5; do
        add_sc layer_d_loopback_limit 0 "${loss}" 0 data 0 100000 0 0 0 dur 3 4 0 none "${ROUNDS}"
    done

elif [[ "${PROFILE}" == "quick" ]]; then
    # Quick PR regression subset (~2-3 min, 1 round, covers 0.1% loss, 0ms limit, --msg-iters, tbf latency 20ms, multiconn)
    for loss in 0 5 20; do
        add_sc layer_a_wan 10 "${loss}" 0 data 100 10000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    done
    for loss in 0 0.1 5 20; do
        add_sc layer_a_wan 100 "${loss}" 0 data 100 10000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    done
    for loss in 0 5 20; do
        add_sc layer_a_wan 300 "${loss}" 0 data 100 10000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    done
    add_sc layer_a_wan 100 5 0 bidir 100 10000 0 0 0 dur 3 1 0 none "${ROUNDS}"

    # B1 short-msg anchor (4KB @ 100ms / 0%, cold + warm_same + warm_new, N=10)
    for mm in cold warm_same warm_new; do
        add_sc layer_b1_short_msg 100 0 0 data 100 10000 0 0 0 bytes 4096 1 10 "${mm}" 1
    done

    # C1 jitter & reorder anchors (TBF latency 20ms + distribution normal)
    add_sc layer_c1_impairment 100 0 0 data 100 10000 10 0 1 dur 3 1 0 none "${ROUNDS}"
    add_sc layer_c1_impairment 100 0 0 data 100 10000 0  5 1 dur 3 1 0 none "${ROUNDS}"

    # C2 shallow queue anchor
    add_sc layer_c2_shallow_queue 100 0 0 data 100 250 0 0 0 dur 3 1 0 none "${ROUNDS}"

    # C3 multiconn anchor (verifies synchronized timing, per-CID SHA-256, Jain's fairness)
    add_sc layer_c3_multiconn 100 1 0 data 500 50000 0 0 0 dur 3 4 0 none "${ROUNDS}"

    # Layer D 0ms limit anchors (0%, 0.1%, 10% single-conn + 5% 4-conn)
    add_sc layer_d_loopback_limit 0 0   0 data 0 100000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    add_sc layer_d_loopback_limit 0 0.1 0 data 0 100000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    add_sc layer_d_loopback_limit 0 10  0 data 0 100000 0 0 0 dur 3 1 0 none "${ROUNDS}"
    add_sc layer_d_loopback_limit 0 5   0 data 0 100000 0 0 0 dur 3 4 0 none "${ROUNDS}"

elif [[ "${MODE}" == "loopback-limit" ]]; then
    local_dur="${DURATION_SECS}"
    if [[ "${DURATION_SECS}" == "5" && -z "${FIXED_BYTES}" ]]; then
        local_dur="3"
    fi
    local_kind="dur"
    local_val="${local_dur}"
    if [[ -n "${FIXED_BYTES}" ]]; then
        local_kind="bytes"
        local_val="${FIXED_BYTES}"
    fi
    for loss in 0 0.1 1 5 10 20; do
        add_sc layer_d_loopback_limit 0 "${loss}" 0 data 0 100000 0 0 0 "${local_kind}" "${local_val}" 1 0 none "${ROUNDS}"
    done
    for loss in 0 5; do
        add_sc layer_d_loopback_limit 0 "${loss}" 0 data 0 100000 0 0 0 "${local_kind}" "${local_val}" 4 0 none "${ROUNDS}"
    done

elif [[ "${MODE}" == "single" ]]; then
    local_kind="dur"
    local_val="${DURATION_SECS}"
    if [[ -n "${FIXED_BYTES}" ]]; then
        local_kind="bytes"
        local_val="${FIXED_BYTES}"
    fi
    local_msg_mode="none"
    if [[ "${MSG_ITERS}" -gt 0 ]]; then
        local_msg_mode="${MSG_MODE}"
        if [[ -z "${FIXED_BYTES}" ]]; then
            local_kind="bytes"
            local_val="4096"
        fi
    fi
    add_sc single "${SINGLE_RTT}" "${SINGLE_LOSS}" "${SINGLE_LOSS_CORR}" "${SINGLE_LOSS_DIR}" \
        "${RATE_MBPS}" "${QUEUE_LIMIT}" "${JITTER_MS}" "${REORDER_PCT}" "${FORCE_TBF}" \
        "${local_kind}" "${local_val}" "${CONNS}" "${MSG_ITERS}" "${local_msg_mode}" "${ROUNDS}"

elif [[ "${MODE}" == "matrix" ]]; then
    local_kind="dur"
    local_val="${DURATION_SECS}"
    if [[ -n "${FIXED_BYTES}" ]]; then
        local_kind="bytes"
        local_val="${FIXED_BYTES}"
    fi
    for pair in \
        "100 1 data" "100 5 data" "100 10 data" "100 20 data" \
        "200 1 data" "200 5 data" "200 10 data" "200 20 data" \
        "100 5 bidir" "100 20 bidir" "200 5 bidir" "200 10 bidir"; do
        read -r r l d <<<"${pair}"
        add_sc legacy_matrix "${r}" "${l}" "${SINGLE_LOSS_CORR}" "${d}" \
            "${RATE_MBPS}" "${QUEUE_LIMIT}" "${JITTER_MS}" "${REORDER_PCT}" "${FORCE_TBF}" \
            "${local_kind}" "${local_val}" "${CONNS}" 0 none "${ROUNDS}"
    done
else
    echo "Error: invalid --mode '${MODE}' (expected matrix, single, or loopback-limit)" >&2
    exit 2
fi

setup_netns
touch "${WORKDIR}/raw_rounds.jsonl"
BENCH_START_TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
WALL_START_EPOCH="$(python3 -c 'import time; print(f"{time.monotonic():.3f}")')"

SC_IDX=0
SC_TOTAL="${#SCENARIOS[@]}"
for sc in "${SCENARIOS[@]}"; do
    SC_IDX=$((SC_IDX + 1))
    read -r suite rtt_ms loss_pct loss_corr loss_dir rate_mbps queue_limit jitter_ms reorder_pct force_tbf load_kind load_val conns msg_iters msg_mode sc_rounds <<<"${sc}"
    apply_netem "${rtt_ms}" "${loss_pct}" "${loss_corr}" "${loss_dir}" "${rate_mbps}" "${queue_limit}" "${jitter_ms}" "${reorder_pct}" "${force_tbf}"
    rate_desc="${rate_mbps}Mbps"
    if [[ "${rate_mbps}" == "0" ]]; then rate_desc="unlimited"; fi
    load_desc="${load_kind}=${load_val}"
    if [[ "${msg_iters}" -gt 0 ]]; then load_desc="msg=${load_val}B(${msg_mode}x${msg_iters})"; fi
    echo "[wan-bench] [${SC_IDX}/${SC_TOTAL}] (${suite}) RTT=${rtt_ms}ms loss=${loss_pct}% corr=${loss_corr}% (${loss_dir}) topo=${CURRENT_TOPOLOGY} jitter=${jitter_ms}ms reorder=${reorder_pct}% rate=${rate_desc} lim=${queue_limit} conns=${conns} ${load_desc} x ${sc_rounds}" >&2
    for ((r = 1; r <= sc_rounds; r++)); do
        run_one_round "${suite}" "${rtt_ms}" "${loss_pct}" "${loss_corr}" "${loss_dir}" \
            "${rate_mbps}" "${queue_limit}" "${jitter_ms}" "${reorder_pct}" \
            "${load_kind}" "${load_val}" "${conns}" "${msg_iters}" "${msg_mode}" "${r}"
    done
done

WALL_ELAPSED_S="$(python3 -c "import time; print(f'{time.monotonic() - float(${WALL_START_EPOCH}):.2f}')")"
GIT_SHA="$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
KERNEL_VER="$(uname -r)"
RUSTC_VER="$(rustc --version 2>/dev/null || echo unknown)"

python3 - \
    "${WORKDIR}/raw_rounds.jsonl" "${GIT_SHA}" "${KERNEL_VER}" "${RUSTC_VER}" "${BENCH_START_TS}" \
    "${PROFILE}" "${MODE}" "${WALL_ELAPSED_S}" "${JSON_OUT}" "${COMPACT_JSON}" \
    "${MD_OUT}" "${COMPARE_JSON}" "${ROTATE_DIR}" <<'PY'
import json, math, os, shutil, statistics, sys
from collections import defaultdict

(
    raw_path, git_sha, kernel_ver, rustc_ver, start_ts,
    profile, mode, wall_elapsed_s, json_out, compact_flag,
    md_out, compare_path, rotate_dir,
) = sys.argv[1:]
compact_json = (compact_flag == "1") or bool(rotate_dir)

rows = [json.loads(line) for line in open(raw_path, encoding="utf-8") if line.strip()]

def payload_key(row):
    if row["msg_iters"] > 0:
        return f"msg{row['load_val']}_{row['msg_mode']}_n{row['msg_iters']}"
    if row["load_kind"] == "bytes":
        return f"bytes{row['load_val']}"
    return f"dur{row['load_val']}s"

def make_scenario_id(row):
    return (
        f"{row['suite']}|{row['topology']}|r{row['rate_mbps']}|q{row['queue_limit']}|"
        f"rtt{row['rtt_ms']}|loss{row['loss_pct']:g}|corr{row['loss_corr_pct']:g}|"
        f"{row['loss_dir']}|j{row['jitter_ms']:g}|ro{row['reorder_pct']:g}|"
        f"{payload_key(row)}|c{row['conns']}"
    )

def fmt_bytes_short(b):
    b = int(b)
    if b >= 1048576 and b % 1048576 == 0:
        return f"{b // 1048576}MiB"
    if b >= 1024 and b % 1024 == 0:
        return f"{b // 1024}KiB"
    return f"{b}B"

def make_scenario_label(row):
    su = row["suite"]
    rtt, loss, ldir = row["rtt_ms"], row["loss_pct"], row["loss_dir"]
    if row["msg_iters"] > 0:
        return f"{fmt_bytes_short(row['load_val'])}/{rtt}ms/{loss:g}%/{row['msg_mode']}"
    if su == "layer_b2_payload":
        return f"{fmt_bytes_short(row['load_val'])}/{row['rate_mbps']}M/{rtt}ms/{loss:g}%"
    if su == "layer_c1_impairment":
        if row["jitter_ms"] > 0:
            return f"{rtt}ms/{loss:g}%/j±{row['jitter_ms']:g}ms"
        if row["reorder_pct"] > 0:
            return f"{rtt}ms/{loss:g}%/ro{row['reorder_pct']:g}%"
        if row["loss_corr_pct"] > 0:
            return f"{rtt}ms/{loss:g}%/corr{row['loss_corr_pct']:g}%"
        return f"{rtt}ms/{loss:g}%/tbf_ctrl"
    if su == "layer_c2_shallow_queue":
        return f"{row['rate_mbps']}M/{rtt}ms/lim{row['queue_limit']}"
    if su == "layer_c3_multiconn":
        return f"{row['rate_mbps']}M/{rtt}ms/{loss:g}%/{row['conns']}c"
    if su == "layer_d_loopback_limit":
        return f"0ms/{loss:g}%/{row['conns']}c"
    if row["conns"] > 1:
        return f"{rtt}ms/{loss:g}%/{ldir}/{row['conns']}c"
    return f"{rtt}ms/{loss:g}%/{ldir}"

groups = defaultdict(list)
order = []
for row in rows:
    sid = make_scenario_id(row)
    if sid not in groups:
        order.append(sid)
    groups[sid].append(row)

def med(vals):
    return statistics.median(vals)

def geomean(vals):
    pos = [v for v in vals if v > 0]
    if not pos:
        return 0.0
    return math.exp(sum(math.log(v) for v in pos) / len(pos))

LEGACY_12 = {
    (100, 1.0, "data"), (100, 5.0, "data"), (100, 10.0, "data"), (100, 20.0, "data"),
    (200, 1.0, "data"), (200, 5.0, "data"), (200, 10.0, "data"), (200, 20.0, "data"),
    (100, 5.0, "bidir"), (100, 20.0, "bidir"), (200, 5.0, "bidir"), (200, 10.0, "bidir"),
}

summaries = []
for sid in order:
    items = groups[sid]
    r0 = items[0]
    rtt_ms = r0["rtt_ms"]
    loss_pct = r0["loss_pct"]

    app_bytes = [x["client"]["app_bytes"] for x in items]
    goodput_mib = [x["client"]["goodput_mib_s"] for x in items]
    goodput_mbps = [x["client"]["goodput_mbps"] for x in items]
    retx_rate = [x["client"]["retransmission_rate"] * 100.0 for x in items]
    wire_ratio = [x["client"]["wire_overhead_ratio"] for x in items]
    bidir_wire_ratio = [
        (x["client"]["wire_bytes_sent"] + x["server"]["wire_bytes_sent"]) / max(x["client"]["app_bytes"], 1)
        for x in items
    ]
    pkt_amp = [x["client"]["pkt_amplification"] for x in items]
    pkts_sent = [x["client"]["packets_sent"] for x in items]
    total_pkts = [x["client"]["packets_sent"] + x["server"]["packets_sent"] for x in items]
    retx_pkts = [x["client"]["retransmissions"] for x in items]
    spurious_retx = [x["client"].get("spurious_retransmissions", 0) for x in items]
    cwnd_kib = [x["client"]["final_cwnd_bytes"] / 1024.0 for x in items]
    srtt_ms = [x["client"]["srtt_ms"] for x in items]
    cli_hwm_mib = [x["client"]["vm_hwm_kib"] / 1024.0 for x in items]
    srv_hwm_mib = [x["server"]["vm_hwm_kib"] / 1024.0 for x in items]
    peak_send_mib = [x["client"]["peak_send_buffered_bytes"] / 1048576.0 for x in items]
    peak_recv_mib = [x["server"]["peak_recv_buffered_bytes"] / 1048576.0 for x in items]
    elapsed_s = [x["client"]["elapsed_ms"] / 1000.0 for x in items]
    cli_kpps = [x["client"].get("bidir_kpps", 0.0) for x in items]
    cli_cpu_pct = [x["client"].get("cpu_pct", 0.0) for x in items]
    srv_cpu_pct = [x["server"].get("cpu_pct", 0.0) for x in items]
    cli_cpu_ms_mib = [x["client"].get("cpu_ms_per_mib", 0.0) for x in items]
    srv_cpu_ms_mib = [x["server"].get("cpu_ms_per_mib", 0.0) for x in items]
    jfi = [x["client"].get("jain_fairness_index", 1.0) for x in items]
    min_conn_gp = [x["client"].get("min_conn_goodput_mib_s", x["client"]["goodput_mib_s"]) for x in items]

    retx_med = med(retx_rate)
    srtt_med = med(srtt_ms)
    loss_ratio = round(retx_med / loss_pct, 2) if loss_pct > 0 else None

    entry = {
        "scenario_id": sid,
        "suite": r0["suite"],
        "scenario": make_scenario_label(r0),
        "topology": r0["topology"],
        "rtt_ms": rtt_ms,
        "loss_pct": loss_pct,
        "loss_corr_pct": r0["loss_corr_pct"],
        "loss_dir": r0["loss_dir"],
        "rate_mbps": r0["rate_mbps"],
        "queue_limit": r0["queue_limit"],
        "jitter_ms": r0["jitter_ms"],
        "reorder_pct": r0["reorder_pct"],
        "load_kind": r0["load_kind"],
        "load_val": r0["load_val"],
        "conns": r0["conns"],
        "rounds": len(items),
        "app_bytes_median": int(round(med(app_bytes))),
        "elapsed_s_median": round(med(elapsed_s), 3),
        "goodput_mib_s_median": round(med(goodput_mib), 4),
        "goodput_mib_s_min": round(min(goodput_mib), 4),
        "goodput_mib_s_max": round(max(goodput_mib), 4),
        "goodput_mbps_median": round(med(goodput_mbps), 3),
        "retransmission_rate_pct_median": round(retx_med, 3),
        "retx_vs_loss_ratio": loss_ratio,
        "wire_overhead_ratio_median": round(med(wire_ratio), 4),
        "bidir_wire_overhead_ratio_median": round(med(bidir_wire_ratio), 4),
        "pkt_amplification_median": round(med(pkt_amp), 3),
        "packets_sent_median": int(round(med(pkts_sent))),
        "total_packets_median": int(round(med(total_pkts))),
        "retransmissions_median": int(round(med(retx_pkts))),
        "spurious_retransmissions_median": int(round(med(spurious_retx))),
        "final_cwnd_kib_median": round(med(cwnd_kib), 1),
        "srtt_ms_median": round(srtt_med, 2),
        "delta_rtt_ms": round(srtt_med - rtt_ms, 2),
        "client_bidir_kpps_median": round(med(cli_kpps), 3),
        "client_cpu_pct_median": round(med(cli_cpu_pct), 2),
        "server_cpu_pct_median": round(med(srv_cpu_pct), 2),
        "client_cpu_ms_per_mib_median": round(med(cli_cpu_ms_mib), 4),
        "server_cpu_ms_per_mib_median": round(med(srv_cpu_ms_mib), 4),
        "jain_fairness_index_median": round(med(jfi), 4),
        "min_conn_goodput_mib_s_median": round(med(min_conn_gp), 4),
        "client_vm_hwm_mib_max": round(max(cli_hwm_mib), 2),
        "server_vm_hwm_mib_max": round(max(srv_hwm_mib), 2),
        "peak_send_buffered_mib_max": round(max(peak_send_mib), 2),
        "peak_recv_buffered_mib_max": round(max(peak_recv_mib), 2),
    }
    if r0["msg_iters"] > 0:
        entry["msg_iters"] = r0["msg_iters"]
        entry["msg_mode"] = r0["msg_mode"]
        entry["p50_ms"] = round(med([x["client"]["p50_ms"] for x in items]), 3)
        entry["p95_ms"] = round(med([x["client"]["p95_ms"] for x in items]), 3)
        entry["max_ms"] = round(max([x["client"]["max_ms"] for x in items]), 3)
        entry["mean_ms"] = round(med([x["client"]["mean_ms"] for x in items]), 3)
    summaries.append(entry)

wan_summaries = [s for s in summaries if s["suite"] in ("layer_a_wan", "legacy_matrix")]
primary_summaries = wan_summaries if wan_summaries else [s for s in summaries if s.get("msg_iters", 0) == 0]
legacy_12_items = [
    s for s in summaries
    if s["suite"] in ("layer_a_wan", "legacy_matrix")
    and (s["rtt_ms"], float(s["loss_pct"]), s["loss_dir"]) in LEGACY_12
    and s["rate_mbps"] == 100 and s["queue_limit"] == 10000
    and s["jitter_ms"] == 0 and s["reorder_pct"] == 0 and s["loss_corr_pct"] == 0 and s["conns"] == 1
    and s.get("msg_iters", 0) == 0 and s["load_kind"] == "dur"
]

all_gp_mib = [s["goodput_mib_s_median"] for s in primary_summaries]
all_gp_mbps = [s["goodput_mbps_median"] for s in primary_summaries]
data_gp_mib = [s["goodput_mib_s_median"] for s in primary_summaries if s["loss_dir"] == "data"]
bidir_gp_mib = [s["goodput_mib_s_median"] for s in primary_summaries if s["loss_dir"] == "bidir"]
all_bidir_amp = [s["bidir_wire_overhead_ratio_median"] for s in primary_summaries]
all_retx = [s["retransmission_rate_pct_median"] for s in primary_summaries]

aggregate = {
    "scenario_count": len(summaries),
    "total_rounds": len(rows),
    "wall_elapsed_s": float(wall_elapsed_s),
    "full_geomean_goodput_mib_s": round(geomean(all_gp_mib), 4),
    "geomean_goodput_mib_s": round(geomean(all_gp_mib), 4),
    "geomean_goodput_mbps": round(geomean(all_gp_mbps), 3),
    "legacy_12_matched_count": len(legacy_12_items),
    "legacy_12_geomean_goodput_mib_s": round(geomean([s["goodput_mib_s_median"] for s in legacy_12_items]), 4),
    "data_geomean_goodput_mib_s": round(geomean(data_gp_mib), 4),
    "bidir_geomean_goodput_mib_s": round(geomean(bidir_gp_mib), 4),
    "mean_retransmission_rate_pct": round(statistics.mean(all_retx), 3) if all_retx else 0.0,
    "mean_bidir_wire_overhead_ratio": round(statistics.mean(all_bidir_amp), 4) if all_bidir_amp else 0.0,
}

report = {
    "schema_version": 2,
    "meta": {
        "git_sha": git_sha,
        "kernel": kernel_ver,
        "rustc": rustc_ver,
        "started_at": start_ts,
        "mtu_bytes": 1500,
        "profile": profile or None,
        "mode": mode if not profile else profile,
        "compact": compact_json,
    },
    "aggregate": aggregate,
    "summary": summaries,
}
if not compact_json:
    report["rounds"] = rows

def to_compact_entry(s):
    c = {
        "id": s["scenario_id"],
        "sc": s["scenario"],
        "gp": [round(s["goodput_mib_s_median"], 3), round(s["goodput_mib_s_min"], 3), round(s["goodput_mib_s_max"], 3)],
        "rt": [round(s["retransmission_rate_pct_median"], 2), s["retx_vs_loss_ratio"]],
        "wr": [round(s["wire_overhead_ratio_median"], 3), round(s["bidir_wire_overhead_ratio_median"], 3)],
        "kp": round(s["client_bidir_kpps_median"], 1),
        "cpu": [
            round(s["client_cpu_pct_median"], 1),
            round(s["server_cpu_pct_median"], 1),
            round(s["client_cpu_ms_per_mib_median"], 2),
            round(s["server_cpu_ms_per_mib_median"], 2),
        ],
        "drtt": round(s["delta_rtt_ms"], 1),
        "rss": [round(s["client_vm_hwm_mib_max"], 1), round(s["server_vm_hwm_mib_max"], 1)],
    }
    if s.get("spurious_retransmissions_median", 0) > 0:
        c["sp"] = s["spurious_retransmissions_median"]
    if s.get("conns", 1) > 1:
        c["jfi"] = [round(s["jain_fairness_index_median"], 3), round(s["min_conn_goodput_mib_s_median"], 2)]
    if s.get("msg_iters", 0) > 0:
        c["lat"] = [s["msg_iters"], round(s["p50_ms"], 2), round(s["p95_ms"], 2), round(s["max_ms"], 2)]
    return c

def write_report_json(path, doc, is_compact):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        if is_compact:
            # Compact per-summary line format keeps full 97-scenario standard matrix under 30 KB.
            f.write("{\n")
            f.write(f'  "schema_version": {json.dumps(doc["schema_version"])},\n')
            f.write(f'  "meta": {json.dumps(doc["meta"], ensure_ascii=False)},\n')
            f.write(f'  "aggregate": {json.dumps(doc["aggregate"], ensure_ascii=False)},\n')
            f.write('  "summary": [\n')
            for idx, item in enumerate(doc["summary"]):
                c_item = to_compact_entry(item)
                comma = "," if idx + 1 < len(doc["summary"]) else ""
                f.write(f"    {json.dumps(c_item, separators=(',', ':'), ensure_ascii=False)}{comma}\n")
            f.write("  ]\n}\n")
        else:
            json.dump(doc, f, indent=2, ensure_ascii=False)

if json_out:
    write_report_json(json_out, report, compact_json)

if rotate_dir:
    os.makedirs(rotate_dir, exist_ok=True)
    latest_path = os.path.join(rotate_dir, "latest.json")
    prev_path = os.path.join(rotate_dir, "previous.json")
    tmp_new = os.path.join(rotate_dir, ".latest.json.tmp")
    write_report_json(tmp_new, report, True)
    if os.path.exists(latest_path):
        shutil.copy2(latest_path, prev_path)
    os.replace(tmp_new, latest_path)
    size_kb = os.path.getsize(latest_path) / 1024.0
    print(f"[wan-bench] Rotated dual-slot JSON in {rotate_dir} (latest.json = {size_kb:.1f} KB)", file=sys.stderr)

# Render summary Markdown (using compare_path if supplied, else previous.json if rotated).
effective_compare = compare_path
if not effective_compare and rotate_dir:
    cand = os.path.join(rotate_dir, "previous.json")
    if os.path.exists(cand):
        effective_compare = cand

tmp_latest = os.path.join(os.path.dirname(raw_path), "latest_rendered.json")
write_report_json(tmp_latest, report, True)
PY

# Render final Markdown summary via the unified renderer.
EFFECTIVE_COMPARE="${COMPARE_JSON}"
if [[ -z "${EFFECTIVE_COMPARE}" && -n "${ROTATE_DIR}" && -f "${ROTATE_DIR}/previous.json" ]]; then
    EFFECTIVE_COMPARE="${ROTATE_DIR}/previous.json"
fi
render_dual_markdown "${EFFECTIVE_COMPARE}" "${WORKDIR}/latest_rendered.json" "${MD_OUT}"
