// Runs the benchmark matrix: every scenario for every pair of Rust and JS
// sender and receiver, under network conditions emulated with `tc netem`.
// The server and client run in their own network namespaces, joined by a
// veth pair. Requires Linux and passwordless sudo, and
// a release build of the Rust peer.
//
// Each cell of the table is the median of several runs.
//
// Usage: node run.mjs <rust-peer-binary> [--filter <substring>] [--runs <n>]
//   [--warmup <s>] [--measure <s>]
// `argc bench` builds the Rust peer and runs this.

import { spawn, execFileSync } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const SERVER_NS = "capnweb-bench-server";
const CLIENT_NS = "capnweb-bench-client";
// The ends of the veth pair joining the namespaces.
const SERVER_END = { namespace: SERVER_NS, device: "bench0", address: "10.77.0.1" };
const CLIENT_END = { namespace: CLIENT_NS, device: "bench1", address: "10.77.0.2" };
const LINK_ENDS = [SERVER_END, CLIENT_END];
const SERVER_ADDRESS = SERVER_END.address;
const JS_PEER = fileURLToPath(new URL("peer.mjs", import.meta.url));
// How long a client may take beyond its warmup and measured phases, which
// covers the peers' own 30 s wait for the receiver's counts to settle.
const CLIENT_GRACE_S = 60;

// Each scenario is a workload under one network condition. A null rate is
// uncapped. Only bulk is limited by bandwidth, and only through flow control
// does it depend on both RTT and rate; the other workloads are limited by CPU
// or round trips, so they run uncapped at a short and a long RTT. Cells where
// every pair saturates the link or waits out the RTT are left out.
const SCENARIOS = [
  { workload: "bulk", rtt: 1, rate: null },
  { workload: "bulk", rtt: 20, rate: "1gbit" },
  { workload: "bulk", rtt: 20, rate: null },
  { workload: "bulk", rtt: 100, rate: null },
  ...["small", "bytes-small", "caps-stream"].flatMap((workload) =>
    [1, 100].map((rtt) => ({ workload, rtt, rate: null }))),
  { workload: "caps-call", rtt: 1, rate: null },
];

// Workloads that only the Rust peer can send: they use the Rust byte-stream
// adapters, which JS lacks.
const RUST_SENDER_ONLY = ["bytes-small"];

// Each pair is [sender, receiver]. The sender is the client.
const PAIRS = [["rust", "rust"], ["js", "js"], ["rust", "js"], ["js", "rust"]];

function scenarioName({ workload, rtt, rate }) {
  return `${workload} rtt=${rtt}ms rate=${rate ?? "uncapped"}`;
}

function sudo(...args) {
  execFileSync("sudo", ["-n", ...args], { stdio: ["ignore", "ignore", "inherit"] });
}

function setUpNamespaces() {
  try {
    execFileSync("sudo", ["-n", "true"], { stdio: "ignore" });
  } catch {
    throw new Error("the benchmark needs passwordless sudo to create network namespaces");
  }
  tearDownNamespaces();
  for (let { namespace } of LINK_ENDS) sudo("ip", "netns", "add", namespace);
  sudo("ip", "link", "add", SERVER_END.device, "netns", SERVER_NS, "type", "veth",
    "peer", "name", CLIENT_END.device, "netns", CLIENT_NS);
  for (let { namespace, device, address } of LINK_ENDS) {
    sudo("ip", "netns", "exec", namespace, "ip", "addr", "add", `${address}/24`, "dev", device);
    sudo("ip", "netns", "exec", namespace, "ip", "link", "set", device, "up");
  }
}

function tearDownNamespaces() {
  for (let { namespace } of LINK_ENDS) {
    try {
      execFileSync("sudo", ["-n", "ip", "netns", "del", namespace], { stdio: "ignore" });
    } catch {
      // It did not exist.
    }
  }
}

// Each end of the link delays and limits what it sends, so each direction
// has its own queue, as on a real link. A one-way delay of half the RTT
// gives the RTT. The qdisc is recreated, since `tc qdisc replace` keeps
// options that the new one leaves out, such as the rate.
function setNetwork({ rtt, rate }) {
  let args = ["delay", `${rtt / 2}ms`, "limit", "100000"];
  if (rate) args.push("rate", rate);
  for (let { namespace, device } of LINK_ENDS) {
    let tc = ["ip", "netns", "exec", namespace, "tc", "qdisc"];
    try {
      execFileSync("sudo", ["-n", ...tc, "del", "dev", device, "root"], { stdio: "ignore" });
    } catch {
      // No root qdisc had been added yet.
    }
    sudo(...tc, "add", "dev", device, "root", "netem", ...args);
  }
}

// Starts `command` inside `namespace` as the calling user.
function spawnInNamespace(namespace, command, args) {
  let uid = process.getuid();
  let gid = process.getgid();
  return spawn("sudo", ["-n", "ip", "netns", "exec", namespace,
    "setpriv", `--reuid=${uid}`, `--regid=${gid}`, "--init-groups",
    command, ...args], { stdio: ["ignore", "pipe", "inherit"] });
}

function peerCommand(language, rustPeer, args) {
  return language === "rust" ? [rustPeer, args] : [process.execPath, [JS_PEER, ...args]];
}

// Returns the first line `child` prints, and discards the rest.
async function firstLine(child) {
  let lines = createInterface({ input: child.stdout });
  let line;
  for await (line of lines) break;
  child.stdout.resume();
  if (line === undefined) throw new Error("peer exited without output");
  return line;
}

// Stops a peer started by spawnInNamespace. sudo runs as root, so it can
// only be signaled through sudo; it relays the signal to the peer.
async function stop(child) {
  if (child.exitCode === null && child.signalCode === null) {
    try {
      sudo("kill", String(child.pid));
    } catch {
      // It exited in the meantime.
    }
  }
  await exited(child);
}

async function exited(child) {
  if (child.exitCode !== null || child.signalCode !== null) return child.exitCode;
  return new Promise((resolve) => child.on("exit", (code) => resolve(code)));
}

// Runs one client against a fresh server. Returns the client's result.
async function runPair([sender, receiver], scenario, options) {
  let server = spawnInNamespace(SERVER_NS,
    ...peerCommand(receiver, options.rustPeer, ["serve", SERVER_ADDRESS]));
  try {
    let listening = await firstLine(server);
    let port = listening.match(/^LISTENING (\d+)$/)?.[1];
    if (!port) throw new Error(`unexpected server output: ${listening}`);
    let client = spawnInNamespace(CLIENT_NS, ...peerCommand(sender, options.rustPeer, [
      "client", `ws://${SERVER_ADDRESS}:${port}/api`, scenario.workload,
      String(options.warmup), String(options.measure),
    ]));
    let timedOut = false;
    let timeout = setTimeout(() => {
      timedOut = true;
      stop(client);
    }, (options.warmup + options.measure + CLIENT_GRACE_S) * 1000);
    let result = await firstLine(client).catch(() => null);
    let code = await exited(client);
    clearTimeout(timeout);
    if (timedOut) throw new Error("client timed out");
    if (code !== 0 || !result) throw new Error(`client exited with code ${code}`);
    return JSON.parse(result);
  } finally {
    await stop(server);
  }
}

function median(values) {
  let sorted = [...values].sort((a, b) => a - b);
  let middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

// A null rate is a pair that does not run the scenario.
function format(rate) {
  if (rate === null) return "-";
  if (rate === undefined) return "ERR";
  return rate >= 100 ? rate.toFixed(0) : rate.toFixed(1);
}

function printTable(rows) {
  let header = ["scenario", "unit", ...PAIRS.map(([s, r]) => `${s}->${r}`), "rust/js"];
  let body = rows.map(({ scenario, unit, rates }) => {
    let rate = (language) => rates[PAIRS.findIndex(([s, r]) => s === language && r === language)];
    let [rust, js] = [rate("rust"), rate("js")];
    let ratio = rust != null && js != null ? (rust / js).toFixed(2) : "-";
    return [scenarioName(scenario), unit ?? "", ...rates.map(format), ratio];
  });
  let widths = header.map((_, i) => Math.max(...[header, ...body].map((row) => row[i].length)));
  for (let row of [header, ...body]) {
    console.log(row.map((cell, i) => i < 2 ? cell.padEnd(widths[i]) : cell.padStart(widths[i]))
      .join("  "));
  }
}

async function main() {
  let { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      filter: { type: "string", default: "" },
      runs: { type: "string", default: "3" },
      warmup: { type: "string", default: "1" },
      measure: { type: "string", default: "5" },
    },
  });
  if (positionals.length !== 1) {
    throw new Error(
      "usage: run.mjs <rust-peer-binary> [--filter <s>] [--runs <n>] [--warmup <s>] [--measure <s>]");
  }
  let options = {
    rustPeer: positionals[0],
    runs: Number(values.runs),
    warmup: Number(values.warmup),
    measure: Number(values.measure),
  };
  let scenarios = SCENARIOS.filter((s) => scenarioName(s).includes(values.filter));
  if (scenarios.length === 0) throw new Error(`no scenario matches ${values.filter}`);

  setUpNamespaces();
  process.on("exit", tearDownNamespaces);
  process.on("SIGINT", () => process.exit(130));
  process.on("SIGTERM", () => process.exit(143));
  let rows = [];
  for (let scenario of scenarios) {
    setNetwork(scenario);
    let row = { scenario, unit: undefined, rates: [] };
    for (let pair of PAIRS) {
      if (pair[0] !== "rust" && RUST_SENDER_ONLY.includes(scenario.workload)) {
        row.rates.push(null);
        continue;
      }
      process.stderr.write(`${scenarioName(scenario)} ${pair.join("->")}...`);
      try {
        let rates = [];
        for (let run = 0; run < options.runs; run++) {
          let result = await runPair(pair, scenario, options);
          row.unit = result.unit;
          rates.push(result.rate);
          process.stderr.write(` ${format(result.rate)}`);
        }
        row.rates.push(median(rates));
        process.stderr.write(` ${row.unit}\n`);
      } catch (e) {
        row.rates.push(undefined);
        process.stderr.write(` failed: ${e.message}\n`);
      }
    }
    rows.push(row);
  }
  printTable(rows);
}

await main();
