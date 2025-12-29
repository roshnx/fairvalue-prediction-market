#pragma once

#include <string>
#include <vector>

struct MarketTokenIds {
  std::string market_slug;
  std::string group_item_title;
  std::string question;
  std::string strike;
  std::string condition_id;
  std::string ws_market_id;
  std::vector<std::string> ws_market_ids;
  std::string yes_asset_id;
  std::string no_asset_id;
};

// Fetches all markets under an event slug and extracts YES/NO CLOB token IDs.
std::vector<MarketTokenIds> fetch_event_markets_and_token_ids(
    const std::string& gamma_host,
    const std::string& gamma_port,
    const std::string& event_slug,
    bool tls_insecure);
