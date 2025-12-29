#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

// Connects to Polymarket market websocket and subscribes to the given asset ids.
// Blocks until disconnected or interrupted.
void run_market_ws(
    const std::string& host,
    const std::string& port,
    const std::string& target,
    const std::string& event_slug,
    const std::vector<std::string>& asset_ids,
    const std::unordered_map<std::string, std::string>* asset_id_to_strike,
    const std::unordered_map<std::string, std::string>* asset_id_to_outcome,
    std::uint32_t batch_size,
    std::uint32_t ping_seconds,
    bool tls_insecure,
    bool print_raw,
    bool ndjson);
