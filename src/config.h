#pragma once

#include <cstdint>
#include <string>

struct Config {
  std::string event_slug = "bitcoin-above-on-december-25";

  std::string gamma_host = "gamma-api.polymarket.com";
  std::string gamma_port = "443";

  std::string ws_host = "ws-subscriptions-clob.polymarket.com";
  std::string ws_port = "443";
  std::string ws_target = "/ws/market";

  // Deribit (JSON-RPC over WebSocket)
  std::string deribit_host = "www.deribit.com";
  std::string deribit_port = "443";
  std::string deribit_target = "/ws/api/v2";
  // Series like: BTC-25DEC25 (currency-expiry). Used to subscribe to all strikes C/P.
  std::string deribit_series = "BTC-25DEC25";

  std::uint32_t batch_size = 200;
  std::uint32_t ping_seconds = 10;

  bool tls_insecure = false;
  bool print_raw = false;

  // Emit newline-delimited JSON (NDJSON) events to stdout for machine parsing.
  // In ndjson mode, human-readable logs should go to stderr.
  bool ndjson = false;
};

Config parse_args(int argc, char** argv);
