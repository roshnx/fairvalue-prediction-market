#include "config.h"
#include "deribit_ws_client.h"
#include "gamma_client.h"
#include "ws_market_client.h"

#include <exception>
#include <iostream>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

struct PolymarketSetup {
  std::vector<std::string> asset_ids;
  std::unordered_map<std::string, std::string> asset_id_to_strike;
  std::unordered_map<std::string, std::string> asset_id_to_outcome;
};

static std::vector<std::string> collect_all_asset_ids(const std::vector<MarketTokenIds>& markets) {
  std::set<std::string> ids;
  for (const auto& m : markets) {
    if (!m.yes_asset_id.empty()) ids.insert(m.yes_asset_id);
    if (!m.no_asset_id.empty()) ids.insert(m.no_asset_id);
  }
  return std::vector<std::string>(ids.begin(), ids.end());
}

static PolymarketSetup prepare_polymarket(const Config& cfg, std::ostream& log) {
  log << "Fetching Gamma event markets for slug='" << cfg.event_slug << "'\n";
  auto markets = fetch_event_markets_and_token_ids(cfg.gamma_host, cfg.gamma_port, cfg.event_slug, cfg.tls_insecure);
  log << "Gamma returned " << markets.size() << " market entries\n";

  PolymarketSetup setup;
  setup.asset_ids = collect_all_asset_ids(markets);
  log << "Extracted " << setup.asset_ids.size() << " unique asset_ids (YES/NO tokens)\n";

  setup.asset_id_to_strike.reserve(markets.size() * 2);
  setup.asset_id_to_outcome.reserve(markets.size() * 2);
  for (const auto& m : markets) {
    if (m.strike.empty()) continue;

    if (!m.yes_asset_id.empty()) {
      setup.asset_id_to_strike[m.yes_asset_id] = m.strike;
      setup.asset_id_to_outcome[m.yes_asset_id] = "YES";
    }
    if (!m.no_asset_id.empty()) {
      setup.asset_id_to_strike[m.no_asset_id] = m.strike;
      setup.asset_id_to_outcome[m.no_asset_id] = "NO";
    }
  }

  if (setup.asset_ids.empty()) {
    throw std::runtime_error(
        "No asset_ids extracted. Try --tls-insecure if TLS verification failed, or verify the event slug.");
  }

  return setup;
}

int main(int argc, char** argv) {
  try {
    Config cfg = parse_args(argc, argv);

    auto& log = cfg.ndjson ? std::cerr : std::cout;

    log << "Running (always) both: event_slug='" << cfg.event_slug << "' series='" << cfg.deribit_series << "'\n";

    // Fetch Polymarket markets first (Gamma is HTTP and quick).
    const auto poly = prepare_polymarket(cfg, log);

    // Run Deribit + Polymarket concurrently.
    std::exception_ptr deribit_err;
    std::exception_ptr poly_err;

    std::thread deribit_thread([&] {
      try {
        log << "Connecting Deribit WSS: wss://" << cfg.deribit_host << cfg.deribit_target << "\n";
        run_deribit_options_ticker_ws(cfg.deribit_host,
                                      cfg.deribit_port,
                                      cfg.deribit_target,
                                      cfg.deribit_series,
                                      cfg.ping_seconds,
                                      cfg.tls_insecure,
                                      cfg.print_raw,
                                      cfg.ndjson);
      } catch (...) {
        deribit_err = std::current_exception();
      }
    });

    std::thread poly_thread([&] {
      try {
        log << "Connecting Polymarket WSS: wss://" << cfg.ws_host << cfg.ws_target << "\n";
        run_market_ws(cfg.ws_host,
                      cfg.ws_port,
                      cfg.ws_target,
                      cfg.event_slug,
                      poly.asset_ids,
                      &poly.asset_id_to_strike,
                      &poly.asset_id_to_outcome,
                      cfg.batch_size,
                      cfg.ping_seconds,
                      cfg.tls_insecure,
                      cfg.print_raw,
                      cfg.ndjson);
      } catch (...) {
        poly_err = std::current_exception();
      }
    });

    deribit_thread.join();
    poly_thread.join();

    if (deribit_err) std::rethrow_exception(deribit_err);
    if (poly_err) std::rethrow_exception(poly_err);
    return 0;
  } catch (const std::runtime_error& e) {
    // parse_args() uses std::runtime_error for both --help output and true errors.
    // Treat "Usage:" as a successful termination.
    const std::string_view msg = e.what() ? std::string_view(e.what()) : std::string_view{};
    const bool is_usage = msg.rfind("Usage:", 0) == 0;
    (is_usage ? std::cout : std::cerr) << msg << "\n";
    return is_usage ? 0 : 1;
  } catch (const std::exception& e) {
    std::cerr << "Error: " << e.what() << "\n";
    return 1;
  }
}
