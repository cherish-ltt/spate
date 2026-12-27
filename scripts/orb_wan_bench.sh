#!/usr/bin/env bash
set -euo pipefail

# OrbStack Debian 13 isolated WAN netem benchmark harness for spate-udp.
# - Runs inside isolated Linux network namespaces (veth pair, MTU 1500, tc netem).
# - Default 100 Mbps symmetric bottleneck rate (--rate-mbps 100; 0 for unlimited) to prevent
#   unrealistic unlimited-veth inflation while keeping an unlimited comparison mode.
# - Zero pollution: traps EXIT/INT/TERM to always remove temporary netns & qdiscs.
# - If invoked on macOS, transparently dispatches into OrbStack VM via `orb -m <machine>`.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

ORB_MACHINE="${ORB_MACHINE:-debian13}"
MODE="matrix"
ROUNDS=3
TIMEOUT_SECS=90
DURATION_SECS="5"
FIXED_BYTES=""
SINGLE_RTT=100
SINGLE_LOSS=5
SINGLE_LOSS_DIR="data"
JITTER_MS="0"
REORDER_PCT="0"
ALLOW_FRAG=0
RATE_MBPS=100
QUEUE_LIMIT=10000
QUEUE_LIMIT_SET=0
JSON_OUT=""
MD_OUT=""
COMPARE_JSON=""

ORIG_ARGS=("$@")

usage() {
    cat <<'EOF'
Usage: scripts/orb_wan_bench.sh [options]

Options:
  --mode matrix|single     Run full 8+4 WAN matrix (default) or a single scenario
  --rounds N               Repetitions per scenario (default: 3)
  --duration-secs S        Sustained send duration per round in seconds (default: 5; ignored if --bytes set)
  --bytes N                Use fixed payload bytes instead of --duration-secs
  --rate-mbps N            Symmetric tc netem rate cap in Mbps; 0 disables rate cap (default: 100)
  --queue-limit N          tc netem packet queue limit (default: 10000)
  --timeout-secs S         Hard per-round timeout in seconds (default: 90)
  --rtt MS                 RTT in ms for --mode single (default: 100)
  --loss PCT               Loss percentage for --mode single (default: 5)
  --loss-dir data|bidir    Loss direction for --mode single (default: data)
  --jitter-ms MS           Symmetric per-direction delay jitter in ms (default: 0, disabled)
  --reorder-pct PCT        Forward-direction packet reorder percentage (default: 0, disabled)
  --allow-frag             Do not drop IPv4 fragments on ingress (for reproducing PMTU fragmentation)
  --json-out PATH          Write full JSON report to PATH
  --md-out PATH            Write Markdown summary table to PATH
  --compare PATH           Compare results against a baseline JSON file
  --machine NAME           OrbStack VM name when invoked from macOS (default: debian13)
  -h, --help               Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --mode) MODE="$2"; shift 2 ;;
        --rounds) ROUNDS="$2"; shift 2 ;;
        --duration-secs) DURATION_SECS="$2"; shift 2 ;;
        --bytes) FIXED_BYTES="$2"; shift 2 ;;
        --rate-mbps) RATE_MBPS="$2"; shift 2 ;;
        --queue-limit) QUEUE_LIMIT="$2"; QUEUE_LIMIT_SET=1; shift 2 ;;
        --timeout-secs) TIMEOUT_SECS="$2"; shift 2 ;;
        --rtt) SINGLE_RTT="$2"; shift 2 ;;
        --loss) SINGLE_LOSS="$2"; shift 2 ;;
        --loss-dir) SINGLE_LOSS_DIR="$2"; shift 2 ;;
        --jitter-ms) JITTER_MS="$2"; shift 2 ;;
        --reorder-pct) REORDER_PCT="$2"; shift 2 ;;
        --allow-frag) ALLOW_FRAG=1; shift ;;
        --json-out) JSON_OUT="$2"; shift 2 ;;
        --md-out) MD_OUT="$2"; shift 2 ;;
        --compare) COMPARE_JSON="$2"; shift 2 ;;
        --machine) ORB_MACHINE="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done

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
            --json-out|--md-out|--compare)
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

# When --rate-mbps > 100 and --queue-limit was not explicitly passed, scale netem queue limit
# proportionally so high-BDP (e.g. 500 Mbps x 200 ms) links do not suffer spurious netem tail-drops,
# while preserving the exact default limit=10000 at --rate-mbps 100.
if [[ "${QUEUE_LIMIT_SET}" -eq 0 && "${RATE_MBPS}" -gt 100 ]]; then
    QUEUE_LIMIT=$(( (RATE_MBPS * 100) ))
    if [[ "${QUEUE_LIMIT}" -lt 50000 ]]; then
        QUEUE_LIMIT=50000
    fi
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
    # Without this, Linux sockets lacking IP_PMTUDISC_DO silently IP-fragment 4096B/9181B DPLPMTUD
    # probes across veth MTU 1500, falsely escalating PMTU and amplifying loss by 1-(1-p)^7.
    if [[ "${ALLOW_FRAG}" -eq 0 ]]; then
        sudo ip netns exec "${NS_C}" tc qdisc add dev "${VETH_C}" clsact
        sudo ip netns exec "${NS_S}" tc qdisc add dev "${VETH_S}" clsact
        sudo ip netns exec "${NS_C}" tc filter add dev "${VETH_C}" ingress protocol ip prio 1 u32 match u16 0x2000 0x2000 at 6 action drop
        sudo ip netns exec "${NS_S}" tc filter add dev "${VETH_S}" ingress protocol ip prio 1 u32 match u16 0x2000 0x2000 at 6 action drop
    fi
}

apply_netem() {
    local rtt_ms="$1"
    local loss_pct="$2"
    local loss_dir="$3"
    local half_rtt
    half_rtt="$(python3 -c "print(f'{${rtt_ms}/2:.1f}'.rstrip('0').rstrip('.'))")"

    local has_jitter=0
    local has_reorder=0
    if python3 -c "import sys; sys.exit(0 if float('${JITTER_MS}') > 0 else 1)"; then
        has_jitter=1
    fi
    if python3 -c "import sys; sys.exit(0 if float('${REORDER_PCT}') > 0 else 1)"; then
        has_reorder=1
    fi

    local fwd_delay_args=(delay "${half_rtt}ms")
    local rev_delay_args=(delay "${half_rtt}ms")
    if [[ "${has_jitter}" -eq 1 ]]; then
        fwd_delay_args+=("${JITTER_MS}ms")
        rev_delay_args+=("${JITTER_MS}ms")
    fi
    if [[ "${has_reorder}" -eq 1 ]]; then
        fwd_delay_args+=(reorder "${REORDER_PCT}%")
    fi

    local fwd_loss_args=()
    local rev_loss_args=()
    if python3 -c "import sys; sys.exit(0 if float('${loss_pct}') > 0 else 1)"; then
        fwd_loss_args=(loss "${loss_pct}%")
        if [[ "${loss_dir}" == "bidir" ]]; then
            rev_loss_args=(loss "${loss_pct}%")
        fi
    fi

    # When jitter or reordering is enabled alongside a rate cap, attach TBF as root and netem
    # as child so netem's internal rate shaper does not re-serialize jittered/reordered packets
    # back into FIFO order. Without jitter/reorder, preserve the exact single-qdisc root netem
    # configuration for 100% comparability with the standard 12-scenario matrix.
    if [[ ( "${has_jitter}" -eq 1 || "${has_reorder}" -eq 1 ) && "${RATE_MBPS}" != "0" ]]; then
        local tbf_burst="128kb"
        local tbf_limit="2mb"
        if [[ "${RATE_MBPS}" -ge 500 ]]; then
            tbf_burst="512kb"
            tbf_limit="8mb"
        fi
        sudo ip netns exec "${NS_C}" tc qdisc del dev "${VETH_C}" root 2>/dev/null || true
        sudo ip netns exec "${NS_S}" tc qdisc del dev "${VETH_S}" root 2>/dev/null || true
        sudo ip netns exec "${NS_C}" tc qdisc add dev "${VETH_C}" root handle 1: tbf \
            rate "${RATE_MBPS}mbit" burst "${tbf_burst}" limit "${tbf_limit}"
        sudo ip netns exec "${NS_C}" tc qdisc add dev "${VETH_C}" parent 1:1 handle 10: netem \
            "${fwd_delay_args[@]}" "${fwd_loss_args[@]}" limit "${QUEUE_LIMIT}"
        sudo ip netns exec "${NS_S}" tc qdisc add dev "${VETH_S}" root handle 1: tbf \
            rate "${RATE_MBPS}mbit" burst "${tbf_burst}" limit "${tbf_limit}"
        sudo ip netns exec "${NS_S}" tc qdisc add dev "${VETH_S}" parent 1:1 handle 10: netem \
            "${rev_delay_args[@]}" "${rev_loss_args[@]}" limit "${QUEUE_LIMIT}"
        return
    fi

    local rate_args=()
    if [[ "${RATE_MBPS}" != "0" ]]; then
        rate_args=(rate "${RATE_MBPS}mbit")
    fi

    sudo ip netns exec "${NS_C}" tc qdisc replace dev "${VETH_C}" root netem \
        "${fwd_delay_args[@]}" "${fwd_loss_args[@]}" "${rate_args[@]}" limit "${QUEUE_LIMIT}"

    sudo ip netns exec "${NS_S}" tc qdisc replace dev "${VETH_S}" root netem \
        "${rev_delay_args[@]}" "${rev_loss_args[@]}" "${rate_args[@]}" limit "${QUEUE_LIMIT}"
}

run_one_round() {
    local rtt_ms="$1"
    local loss_pct="$2"
    local loss_dir="$3"
    local round="$4"
    local seed=$(( 0x5A170000 + rtt_ms * 1000 + loss_pct * 10 + round ))

    local srv_out="${WORKDIR}/srv_${rtt_ms}_${loss_pct}_${loss_dir}_${round}.log"
    local cli_out="${WORKDIR}/cli_${rtt_ms}_${loss_pct}_${loss_dir}_${round}.log"
    rm -f "${srv_out}" "${cli_out}"

    sudo env "SPATE_FEC_MODE=${SPATE_FEC_MODE:-}" ip netns exec "${NS_S}" "${BIN_PATH}" server \
        --bind "${IP_S}:0" \
        --timeout-secs "${TIMEOUT_SECS}" \
        >"${srv_out}" 2>&1 &
    SERVER_PID=$!

    local ready_addr=""
    local waited=0
    while [[ ${waited} -lt 50 ]]; do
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

    local payload_args=()
    if [[ -n "${FIXED_BYTES}" ]]; then
        payload_args=(--bytes "${FIXED_BYTES}")
    else
        payload_args=(--duration-secs "${DURATION_SECS}")
    fi

    local cli_rc=0
    sudo env "SPATE_FEC_MODE=${SPATE_FEC_MODE:-}" ip netns exec "${NS_C}" "${BIN_PATH}" client \
        --connect "${ready_addr}" \
        "${payload_args[@]}" \
        --seed "${seed}" \
        --timeout-secs "${TIMEOUT_SECS}" \
        >"${cli_out}" 2>&1 || cli_rc=$?

    local srv_rc=0
    wait "${SERVER_PID}" || srv_rc=$?
    SERVER_PID=""

    if [[ ${cli_rc} -ne 0 || ${srv_rc} -ne 0 ]]; then
        echo "Round failed (rtt=${rtt_ms}ms loss=${loss_pct}% dir=${loss_dir} round=${round} cli_rc=${cli_rc} srv_rc=${srv_rc})" >&2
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

    python3 - "${rtt_ms}" "${loss_pct}" "${loss_dir}" "${round}" "${cli_json}" "${srv_json}" >> "${WORKDIR}/raw_rounds.jsonl" <<'PY'
import json, sys
rtt_ms = int(sys.argv[1])
loss_pct = float(sys.argv[2])
loss_dir = sys.argv[3]
round_idx = int(sys.argv[4])
cli = json.loads(sys.argv[5])
srv = json.loads(sys.argv[6])
assert cli["sha256"] == srv["sha256"], f"SHA-256 mismatch: {cli['sha256']} != {srv['sha256']}"
assert cli["app_bytes"] == srv["app_bytes"], f"Byte count mismatch: {cli['app_bytes']} != {srv['app_bytes']}"
rec = {
    "rtt_ms": rtt_ms,
    "loss_pct": loss_pct,
    "loss_dir": loss_dir,
    "round": round_idx,
    "client": cli,
    "server": srv,
}
print(json.dumps(rec))
PY
}

setup_netns

# Scenario list: "rtt_ms loss_pct loss_dir"
SCENARIOS=()
if [[ "${MODE}" == "single" ]]; then
    SCENARIOS+=("${SINGLE_RTT} ${SINGLE_LOSS} ${SINGLE_LOSS_DIR}")
elif [[ "${MODE}" == "matrix" ]]; then
    # Primary 8-point WAN matrix: symmetric delay (RTT/2 each way), data-direction loss.
    SCENARIOS+=(
        "100 1 data"
        "100 5 data"
        "100 10 data"
        "100 20 data"
        "200 1 data"
        "200 5 data"
        "200 10 data"
        "200 20 data"
        # Full 4-point bidirectional symmetric loss controls (data + ACK loss).
        "100 5 bidir"
        "100 20 bidir"
        "200 5 bidir"
        "200 10 bidir"
    )
else
    echo "Error: invalid --mode '${MODE}' (expected matrix or single)" >&2
    exit 2
fi

touch "${WORKDIR}/raw_rounds.jsonl"
BENCH_START_TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
LOAD_DESC="${FIXED_BYTES:+bytes=${FIXED_BYTES}}"
LOAD_DESC="${LOAD_DESC:-duration=${DURATION_SECS}s}"
RATE_DESC="${RATE_MBPS}Mbps"
if [[ "${RATE_MBPS}" == "0" ]]; then
    RATE_DESC="unlimited"
fi

for sc in "${SCENARIOS[@]}"; do
    read -r rtt_ms loss_pct loss_dir <<<"${sc}"
    apply_netem "${rtt_ms}" "${loss_pct}" "${loss_dir}"
    echo "[wan-bench] Scenario: RTT=${rtt_ms}ms loss=${loss_pct}% (${loss_dir}) jitter=${JITTER_MS}ms reorder=${REORDER_PCT}% rate=${RATE_DESC} limit=${QUEUE_LIMIT} ${LOAD_DESC} x ${ROUNDS} rounds" >&2
    for ((r = 1; r <= ROUNDS; r++)); do
        run_one_round "${rtt_ms}" "${loss_pct}" "${loss_dir}" "${r}"
    done
done

GIT_SHA="$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
KERNEL_VER="$(uname -r)"
RUSTC_VER="$(rustc --version 2>/dev/null || echo unknown)"

python3 - "${WORKDIR}/raw_rounds.jsonl" "${GIT_SHA}" "${KERNEL_VER}" "${RUSTC_VER}" "${BENCH_START_TS}" "${RATE_MBPS}" "${QUEUE_LIMIT}" "${LOAD_DESC}" "${JITTER_MS}" "${REORDER_PCT}" "${JSON_OUT}" "${MD_OUT}" "${COMPARE_JSON}" <<'PY'
import json, math, statistics, sys
from collections import defaultdict

(
    raw_path,
    git_sha,
    kernel_ver,
    rustc_ver,
    start_ts,
    rate_mbps,
    queue_limit,
    load_desc,
    jitter_ms,
    reorder_pct,
    json_out,
    md_out,
    compare_path,
) = sys.argv[1:]
rows = [json.loads(line) for line in open(raw_path, encoding="utf-8") if line.strip()]

groups = defaultdict(list)
order = []
for row in rows:
    key = (row["rtt_ms"], row["loss_pct"], row["loss_dir"])
    if key not in groups:
        order.append(key)
    groups[key].append(row)

def med(vals):
    return statistics.median(vals)

def geomean(vals):
    pos = [v for v in vals if v > 0]
    if not pos:
        return 0.0
    return math.exp(sum(math.log(v) for v in pos) / len(pos))

summaries = []
for key in order:
    rtt_ms, loss_pct, loss_dir = key
    items = groups[key]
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
    srv_pkts_sent = [x["server"]["packets_sent"] for x in items]
    total_pkts = [x["client"]["packets_sent"] + x["server"]["packets_sent"] for x in items]
    pkts_recv = [x["client"]["packets_recv"] for x in items]
    retx_pkts = [x["client"]["retransmissions"] for x in items]
    spurious_retx = [x["client"].get("spurious_retransmissions", 0) for x in items]
    cwnd_kib = [x["client"]["final_cwnd_bytes"] / 1024.0 for x in items]
    srtt_ms = [x["client"]["srtt_ms"] for x in items]
    cli_hwm_mib = [x["client"]["vm_hwm_kib"] / 1024.0 for x in items]
    srv_hwm_mib = [x["server"]["vm_hwm_kib"] / 1024.0 for x in items]
    peak_send_mib = [x["client"]["peak_send_buffered_bytes"] / 1048576.0 for x in items]
    peak_recv_mib = [x["server"]["peak_recv_buffered_bytes"] / 1048576.0 for x in items]
    elapsed_s = [x["client"]["elapsed_ms"] / 1000.0 for x in items]

    retx_med = med(retx_rate)
    loss_ratio = (retx_med / loss_pct) if loss_pct > 0 else 0.0

    summaries.append({
        "scenario": f"{rtt_ms}ms/{loss_pct:g}%/{loss_dir}",
        "rtt_ms": rtt_ms,
        "loss_pct": loss_pct,
        "loss_dir": loss_dir,
        "app_bytes_median": int(round(med(app_bytes))),
        "rounds": len(items),
        "elapsed_s_median": round(med(elapsed_s), 3),
        "goodput_mib_s_median": round(med(goodput_mib), 4),
        "goodput_mib_s_min": round(min(goodput_mib), 4),
        "goodput_mib_s_max": round(max(goodput_mib), 4),
        "goodput_mbps_median": round(med(goodput_mbps), 3),
        "goodput_mbps_min": round(min(goodput_mbps), 3),
        "goodput_mbps_max": round(max(goodput_mbps), 3),
        "retransmission_rate_pct_median": round(retx_med, 3),
        "retransmission_rate_pct_min": round(min(retx_rate), 3),
        "retransmission_rate_pct_max": round(max(retx_rate), 3),
        "retx_vs_loss_ratio": round(loss_ratio, 2),
        "wire_overhead_ratio_median": round(med(wire_ratio), 4),
        "bidir_wire_overhead_ratio_median": round(med(bidir_wire_ratio), 4),
        "pkt_amplification_median": round(med(pkt_amp), 3),
        "packets_sent_median": int(round(med(pkts_sent))),
        "server_packets_sent_median": int(round(med(srv_pkts_sent))),
        "total_packets_median": int(round(med(total_pkts))),
        "packets_recv_median": int(round(med(pkts_recv))),
        "retransmissions_median": int(round(med(retx_pkts))),
        "spurious_retransmissions_median": int(round(med(spurious_retx))),
        "final_cwnd_kib_median": round(med(cwnd_kib), 1),
        "srtt_ms_median": round(med(srtt_ms), 2),
        "client_vm_hwm_mib_max": round(max(cli_hwm_mib), 2),
        "server_vm_hwm_mib_max": round(max(srv_hwm_mib), 2),
        "peak_send_buffered_mib_max": round(max(peak_send_mib), 2),
        "peak_recv_buffered_mib_max": round(max(peak_recv_mib), 2),
    })

all_goodput_mib = [s["goodput_mib_s_median"] for s in summaries]
all_goodput_mbps = [s["goodput_mbps_median"] for s in summaries]
data_goodput_mib = [s["goodput_mib_s_median"] for s in summaries if s["loss_dir"] == "data"]
bidir_goodput_mib = [s["goodput_mib_s_median"] for s in summaries if s["loss_dir"] == "bidir"]
all_bidir_amp = [s["bidir_wire_overhead_ratio_median"] for s in summaries]
all_retx = [s["retransmission_rate_pct_median"] for s in summaries]

aggregate = {
    "geomean_goodput_mib_s": round(geomean(all_goodput_mib), 4),
    "geomean_goodput_mbps": round(geomean(all_goodput_mbps), 3),
    "data_geomean_goodput_mib_s": round(geomean(data_goodput_mib), 4),
    "bidir_geomean_goodput_mib_s": round(geomean(bidir_goodput_mib), 4),
    "mean_retransmission_rate_pct": round(statistics.mean(all_retx), 3) if all_retx else 0.0,
    "mean_bidir_wire_overhead_ratio": round(statistics.mean(all_bidir_amp), 4) if all_bidir_amp else 0.0,
}

rate_int = int(rate_mbps)
rate_label = f"{rate_int}Mbps" if rate_int > 0 else "unlimited"

report = {
    "meta": {
        "git_sha": git_sha,
        "kernel": kernel_ver,
        "rustc": rustc_ver,
        "started_at": start_ts,
        "mtu_bytes": 1500,
        "rate_mbps": rate_int,
        "queue_limit": int(queue_limit),
        "jitter_ms": float(jitter_ms),
        "reorder_pct": float(reorder_pct),
        "load_mode": load_desc,
    },
    "aggregate": aggregate,
    "summary": summaries,
    "rounds": rows,
}

if json_out:
    with open(json_out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

baseline_map = {}
baseline_agg = None
if compare_path:
    base = json.load(open(compare_path, encoding="utf-8"))
    baseline_agg = base.get("aggregate")
    for s in base.get("summary", []):
        baseline_map[s["scenario"]] = s

extra_netem = ""
if float(jitter_ms) > 0:
    extra_netem += f", `jitter=±{jitter_ms}ms`"
if float(reorder_pct) > 0:
    extra_netem += f", `reorder={reorder_pct}%`"

lines = []
lines.append(
    f"### OrbStack Debian 13 WAN `tc netem` 弱网基准汇总 "
    f"(`git={git_sha}`, MTU=1500B, `rate={rate_label}`, `limit={queue_limit}`{extra_netem}, `{load_desc}`)"
)
lines.append("")
agg_line = (
    f"- **全矩阵几何平均有效吞吐 (`geomean_goodput_mib_s`)**：**{aggregate['geomean_goodput_mib_s']:.3f} MiB/s** "
    f"({aggregate['geomean_goodput_mbps']:.2f} Mbps)"
)
if data_goodput_mib and bidir_goodput_mib:
    agg_line += (
        f"（`data` 8档：{aggregate['data_geomean_goodput_mib_s']:.3f} MiB/s；"
        f"`bidir` {len(bidir_goodput_mib)}档：{aggregate['bidir_geomean_goodput_mib_s']:.3f} MiB/s）"
    )
if baseline_agg and baseline_agg.get("geomean_goodput_mib_s", 0) > 0:
    b_geo = baseline_agg["geomean_goodput_mib_s"]
    d_geo = (aggregate["geomean_goodput_mib_s"] - b_geo) / b_geo * 100.0
    agg_line += f" | **vs 基线：`{d_geo:+.2f}%`**"
lines.append(agg_line)
lines.append(
    f"- **全矩阵平均重传率 / 双向总字节放大比**：`{aggregate['mean_retransmission_rate_pct']:.2f}%` / "
    f"`{aggregate['mean_bidir_wire_overhead_ratio']:.3f}x`"
)
lines.append("")

header = (
    "| 场景 (RTT/丢包/方向) | 交付量 / 耗时 | Goodput 中位数 (min–max) | 折合 Mbps | 重传率 `retx/sent` (vs 丢包倍数) | "
    "单向/双向字节放大 `wire/app` | `cli` / `tot_pkts` / `retx` (`spur`) | `srtt` / `final_cwnd` | 峰值 RSS (C/S) | 峰值缓冲 (Send/Recv) |"
)
sep = "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
if baseline_map:
    header += " 吞吐 vs 基线 | 重传 vs 基线 |"
    sep += " ---: | ---: |"
lines.append(header)
lines.append(sep)

for s in summaries:
    mb = s["app_bytes_median"] / 1048576.0
    row_str = (
        f"| `{s['scenario']}` | {mb:.2f} MiB / {s['elapsed_s_median']:.2f}s | "
        f"**{s['goodput_mib_s_median']:.3f} MiB/s** ({s['goodput_mib_s_min']:.3f}–{s['goodput_mib_s_max']:.3f}) | "
        f"{s['goodput_mbps_median']:.2f} | "
        f"{s['retransmission_rate_pct_median']:.2f}% ({s['retx_vs_loss_ratio']:.2f}x) | "
        f"{s['wire_overhead_ratio_median']:.3f}x / {s['bidir_wire_overhead_ratio_median']:.3f}x | "
        f"{s['packets_sent_median']} / {s['total_packets_median']} / {s['retransmissions_median']} ({s['spurious_retransmissions_median']}) | "
        f"{s['srtt_ms_median']:.1f}ms / {s['final_cwnd_kib_median']:.0f}KiB | "
        f"{s['client_vm_hwm_mib_max']:.1f} / {s['server_vm_hwm_mib_max']:.1f} MiB | "
        f"{s['peak_send_buffered_mib_max']:.2f} / {s['peak_recv_buffered_mib_max']:.2f} MiB |"
    )
    if baseline_map:
        b = baseline_map.get(s["scenario"])
        if b and b["goodput_mib_s_median"] > 0:
            dg = (s["goodput_mib_s_median"] - b["goodput_mib_s_median"]) / b["goodput_mib_s_median"] * 100.0
            dr = s["retransmission_rate_pct_median"] - b["retransmission_rate_pct_median"]
            row_str += f" {dg:+.1f}% | {dr:+.2f}pp |"
        else:
            row_str += " — | — |"
    lines.append(row_str)

md_text = "\n".join(lines) + "\n"
if md_out:
    with open(md_out, "w", encoding="utf-8") as f:
        f.write(md_text)

print(md_text)
PY
