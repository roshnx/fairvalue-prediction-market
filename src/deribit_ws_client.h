#pragma once

#include <cstdint>
#include <string>

// Connects to Deribit JSON-RPC WebSocket and subscribes to all option tickers for a series.
//
// series format: <CURRENCY>-<EXPIRY> e.g. "BTC-25DEC25"
//
// Uses ticker.<instrument>.raw for each option instrument in the series.
void run_deribit_options_ticker_ws(const std::string& host,
                                  const std::string& port,
                                  const std::string& target,
                                  const std::string& series,
                                  std::uint32_t ping_seconds,
                                  bool tls_insecure,
                                  bool print_raw,
                                  bool ndjson);
