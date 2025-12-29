#include "config.h"

#include <cctype>
#include <cstdlib>
#include <stdexcept>

static std::uint32_t parse_u32(const char* s, const char* flag) {
  if (!s || !*s) throw std::runtime_error(std::string(flag) + " requires a value");
  char* end = nullptr;
  unsigned long v = std::strtoul(s, &end, 10);
  if (!end || *end != '\0') throw std::runtime_error(std::string(flag) + " must be an integer");
  if (v > 0xFFFF'FFFFul) throw std::runtime_error(std::string(flag) + " out of range");
  return static_cast<std::uint32_t>(v);
}

static bool parse_bool(const char* s, const char* flag) {
  if (!s || !*s) throw std::runtime_error(std::string(flag) + " requires a value");
  std::string v = s;
  for (auto& ch : v) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  if (v == "1" || v == "true" || v == "t" || v == "yes" || v == "y" || v == "on") return true;
  if (v == "0" || v == "false" || v == "f" || v == "no" || v == "n" || v == "off") return false;
  throw std::runtime_error(std::string(flag) + " must be a boolean (true/false)");
}

static void print_help() {
  throw std::runtime_error(
      "Usage: prediction.exe [options]\n"
      "\n"
      "Options:\n"
      "  --event-slug <slug>       Gamma event slug (default: bitcoin-above-on-december-25)\n"
      "  --deribit-series <series> Deribit options series like BTC-25DEC25 (default: BTC-25DEC25)\n"
      "  --batch-size <n>          Subscribe assets_ids in batches (default: 200)\n"
      "  --ping-seconds <n>        Send text PING every N seconds (default: 10)\n"
      "  --tls-insecure            Disable TLS verification (dev only)\n"
    "  --print-raw               Print full raw websocket messages\n"
    "  --print_raw               Alias for --print-raw\n"
      "  --ndjson                  Emit NDJSON events to stdout (for Python reader)\n"
      "  -h, --help                Print this help\n");
}

Config parse_args(int argc, char** argv) {
  Config cfg;

  for (int i = 1; i < argc; i++) {
    const std::string a = argv[i] ? argv[i] : "";

    if (a == "-h" || a == "--help") {
      print_help();
    } else if (a == "--event-slug") {
      if (i + 1 >= argc) throw std::runtime_error("--event-slug requires a value");
      cfg.event_slug = argv[++i];
    } else if (a == "--deribit-series") {
      if (i + 1 >= argc) throw std::runtime_error("--deribit-series requires a value");
      cfg.deribit_series = argv[++i];
    } else if (a == "--batch-size") {
      if (i + 1 >= argc) throw std::runtime_error("--batch-size requires a value");
      cfg.batch_size = parse_u32(argv[++i], "--batch-size");
    } else if (a == "--ping-seconds") {
      if (i + 1 >= argc) throw std::runtime_error("--ping-seconds requires a value");
      cfg.ping_seconds = parse_u32(argv[++i], "--ping-seconds");
    } else if (a == "--tls-insecure") {
      cfg.tls_insecure = true;
    } else if (a == "--ndjson") {
      cfg.ndjson = true;
    } else if (a == "--print-raw" || a == "--print_raw") {
      // Accept either a bare flag (sets true) or an explicit value:
      //   --print-raw true
      //   --print_raw False
      if (i + 1 < argc) {
        const std::string next = argv[i + 1] ? argv[i + 1] : "";
        if (!next.empty() && next[0] != '-') {
          cfg.print_raw = parse_bool(argv[++i], a.c_str());
        } else {
          cfg.print_raw = true;
        }
      } else {
        cfg.print_raw = true;
      }
    } else {
      throw std::runtime_error("Unknown arg: " + a + " (use --help)");
    }
  }

  if (cfg.event_slug.empty()) {
    throw std::runtime_error("--event-slug cannot be empty");
  }
  if (cfg.deribit_series.empty()) {
    throw std::runtime_error("--deribit-series cannot be empty");
  }
  if (cfg.batch_size == 0) {
    throw std::runtime_error("--batch-size must be > 0");
  }
  if (cfg.ping_seconds == 0) {
    throw std::runtime_error("--ping-seconds must be > 0");
  }

  return cfg;
}
