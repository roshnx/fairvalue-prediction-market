#include "deribit_ws_client.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/version.hpp>
#include <boost/beast/websocket.hpp>
#include <nlohmann/json.hpp>

        ERR_clear_error();
        continue;
      }

      if (X509_STORE_add_cert(store, x509) != 1) {
        const unsigned long err = ERR_peek_last_error();
        const int reason = static_cast<int>(ERR_GET_REASON(err));
        // Ignore duplicates.
        if (reason == X509_R_CERT_ALREADY_IN_HASH_TABLE) {
          ERR_clear_error();
        }
      }

      X509_free(x509);
    }

    CertCloseStore(hStore, 0);
  };

  // Current user and local machine roots.
  load_from_store(CERT_SYSTEM_STORE_CURRENT_USER);
  load_from_store(CERT_SYSTEM_STORE_LOCAL_MACHINE);
}
#endif

static std::vector<std::vector<std::string>> chunk_strings(const std::vector<std::string>& items, std::size_t chunk_size) {
  std::vector<std::vector<std::string>> chunks;
  if (chunk_size == 0) return chunks;
  chunks.reserve((items.size() + chunk_size - 1) / chunk_size);
  for (std::size_t i = 0; i < items.size(); i += chunk_size) {
    std::size_t n = std::min(chunk_size, items.size() - i);
    chunks.emplace_back(items.begin() + static_cast<std::ptrdiff_t>(i), items.begin() + static_cast<std::ptrdiff_t>(i + n));
  }
  return chunks;
}

static std::optional<double> get_optional_double(const nlohmann::json& j, const char* key) {
  try {
    if (!j.contains(key)) return std::nullopt;
    const auto& v = j.at(key);
    if (v.is_null()) return std::nullopt;
    if (v.is_number()) return v.get<double>();
    if (v.is_string()) {
      const std::string s = v.get<std::string>();
      if (s.empty()) return std::nullopt;
      return std::stod(s);
    }
  } catch (...) {
  }
  return std::nullopt;
}

// Like get_optional_double, but also reports whether the field existed.
// Important for incremental feeds where missing key means "no update".
static bool read_double_field(const nlohmann::json& j, const char* key, std::optional<double>& out) {
  try {
    if (!j.contains(key)) return false;
    const auto& v = j.at(key);
    if (v.is_null()) {
      out = std::nullopt;
      return true;
    }
    if (v.is_number()) {
      out = v.get<double>();
      return true;
    }
    if (v.is_string()) {
      const std::string s = v.get<std::string>();
      if (s.empty()) {
        out = std::nullopt;
        return true;
      }
      out = std::stod(s);
      return true;
    }
  } catch (...) {
  }
  // If present but unparsable, treat as clearing.
  out = std::nullopt;
  return true;
}

static bool read_int64_field(const nlohmann::json& j, const char* key, std::optional<long long>& out) {
  try {
    if (!j.contains(key)) return false;
    const auto& v = j.at(key);
    if (v.is_null()) {
      out = std::nullopt;
      return true;
    }
    if (v.is_number_integer()) {
      out = v.get<long long>();
      return true;
    }
    if (v.is_number()) {
      out = static_cast<long long>(v.get<double>());
      return true;
    }
  } catch (...) {
  }
  out = std::nullopt;
  return true;
}

static bool parse_series(const std::string& series, std::string& currency_out, std::string& expiry_out) {
  // series: BTC-25DEC25
  auto dash = series.find('-');
  if (dash == std::string::npos) return false;
  currency_out = series.substr(0, dash);
  expiry_out = series.substr(dash + 1);
  if (currency_out.empty() || expiry_out.empty()) return false;
  return true;
}

struct OptionTicker {
  bool has = false;
  std::optional<double> best_bid_price;
  std::optional<double> best_bid_amount;
  std::optional<double> best_ask_price;
  std::optional<double> best_ask_amount;
  std::optional<double> bid_iv;
  std::optional<double> ask_iv;
  std::optional<double> mark_iv;
  // Deribit inverse options are quoted/settled in coin; strike is USD.
  // Capturing index/underlying/mark enables converting premiums into USD for PDFs.
  std::optional<double> index_price;      // USD per coin
  std::optional<double> underlying_price; // USD per coin (may match index)
  std::optional<double> mark_price;       // option mark price (coin)
  std::optional<long long> timestamp_ms;
};

struct InstrumentMeta {
  std::optional<long long> creation_timestamp_ms;
  std::optional<long long> expiration_timestamp_ms;
  std::optional<double> strike;
  std::optional<std::string> option_type; // "call" / "put" (from get_instruments)
};

struct StrikePair {
  OptionTicker call;
  OptionTicker put;
};

struct BookLevel {
  double price = 0.0;
  double amount = 0.0;
};

struct OrderBook {
  // Best-effort: we store whatever depth we receive from Deribit.
  // When using the incremental book channel (book.<instrument>.100ms), we update this map
  // using new/change/delete actions.
  std::unordered_map<double, double> bids_by_price;
  std::unordered_map<double, double> asks_by_price;
  std::optional<long long> timestamp_ms;
  std::optional<long long> change_id;
};

static bool set_if_changed(std::optional<double>& dst, const std::optional<double>& src) {
  if (dst.has_value() != src.has_value()) {
    dst = src;
    return true;
  }
  if (!dst.has_value()) return false;
  if (*dst != *src) {
    dst = src;
    return true;
  }
  return false;
}

static bool set_if_changed_ll(std::optional<long long>& dst, const std::optional<long long>& src) {
  if (dst.has_value() != src.has_value()) {
    dst = src;
    return true;
  }
  if (!dst.has_value()) return false;
  if (*dst != *src) {
    dst = src;
    return true;
  }
  return false;
}

static void print_opt(const std::optional<double>& v) {
  if (!v.has_value()) {
    std::cout << "-";
    return;
  }
  std::cout << *v;
}

static void print_opt_ll(const std::optional<long long>& v) {
  if (!v.has_value()) {
    std::cout << "-";
    return;
  }
  std::cout << *v;
}

static void print_strike_line(const std::string& series, const std::string& strike, const StrikePair& sp) {
  // In ndjson mode, this function is bypassed in favor of a structured event.
  const auto print_one = [&](const char* label, const OptionTicker& t) {
    std::cout << " " << label << " bid=";
    print_opt(t.best_bid_price);
    std::cout << "@";
    print_opt(t.best_bid_amount);

    std::cout << " ask=";
    print_opt(t.best_ask_price);
    std::cout << "@";
    print_opt(t.best_ask_amount);

    std::cout << " iv(bid/ask/mark)=";
    print_opt(t.bid_iv);
    std::cout << "/";
    print_opt(t.ask_iv);
    std::cout << "/";
    print_opt(t.mark_iv);

    std::cout << " ts=";
    print_opt_ll(t.timestamp_ms);
  };

  std::cout << "series=" << series << " strike=" << strike;
  print_one("C", sp.call);
  print_one("P", sp.put);
  std::cout << "\n";
}

static std::optional<double> try_parse_strike_as_double(const std::string& strike);

static void emit_deribit_strike_ndjson(const std::string& series,
                                       const std::optional<long long>& expiration_timestamp_ms,
                                       const std::string& strike,
                                       const StrikePair& sp) {
  nlohmann::json ev;
  ev["type"] = "deribit.strike";
  ev["series"] = series;
  ev["expiry_ts_ms"] = expiration_timestamp_ms.has_value() ? nlohmann::json(*expiration_timestamp_ms) : nlohmann::json(nullptr);

  const auto strike_num = try_parse_strike_as_double(strike);
  ev["strike"] = strike_num.has_value() ? nlohmann::json(*strike_num) : nlohmann::json(strike);

  const auto encode_ticker = [&](const OptionTicker& t) {
    nlohmann::json o;
    o["bid"] = t.best_bid_price.has_value() ? nlohmann::json(*t.best_bid_price) : nlohmann::json(nullptr);
    o["bid_sz"] = t.best_bid_amount.has_value() ? nlohmann::json(*t.best_bid_amount) : nlohmann::json(nullptr);
    o["ask"] = t.best_ask_price.has_value() ? nlohmann::json(*t.best_ask_price) : nlohmann::json(nullptr);
    o["ask_sz"] = t.best_ask_amount.has_value() ? nlohmann::json(*t.best_ask_amount) : nlohmann::json(nullptr);
    o["bid_iv"] = t.bid_iv.has_value() ? nlohmann::json(*t.bid_iv) : nlohmann::json(nullptr);
    o["ask_iv"] = t.ask_iv.has_value() ? nlohmann::json(*t.ask_iv) : nlohmann::json(nullptr);
    o["mark_iv"] = t.mark_iv.has_value() ? nlohmann::json(*t.mark_iv) : nlohmann::json(nullptr);
    o["index_price"] = t.index_price.has_value() ? nlohmann::json(*t.index_price) : nlohmann::json(nullptr);
    o["underlying_price"] = t.underlying_price.has_value() ? nlohmann::json(*t.underlying_price) : nlohmann::json(nullptr);
    o["mark_price"] = t.mark_price.has_value() ? nlohmann::json(*t.mark_price) : nlohmann::json(nullptr);
    o["ts_ms"] = t.timestamp_ms.has_value() ? nlohmann::json(*t.timestamp_ms) : nlohmann::json(nullptr);
    return o;
  };

  ev["call"] = encode_ticker(sp.call);
  ev["put"] = encode_ticker(sp.put);

  // Timestamp heuristic: prefer call ts, fall back to put.
  if (sp.call.timestamp_ms.has_value()) ev["ts_ms"] = *sp.call.timestamp_ms;
  else if (sp.put.timestamp_ms.has_value()) ev["ts_ms"] = *sp.put.timestamp_ms;
  else ev["ts_ms"] = nullptr;

  std::cout << ev.dump() << "\n";
}

static std::optional<double> try_parse_strike_as_double(const std::string& strike) {
  try {
    if (strike.empty()) return std::nullopt;
    std::size_t idx = 0;
    double v = std::stod(strike, &idx);
    if (idx != strike.size()) return std::nullopt;
    return v;
  } catch (...) {
    return std::nullopt;
  }
}

static void print_full_chain(const std::string& series, const std::unordered_map<std::string, StrikePair>& strike_to_pair) {
  std::vector<std::string> strikes;
  strikes.reserve(strike_to_pair.size());
  for (const auto& kv : strike_to_pair) strikes.push_back(kv.first);

  std::sort(strikes.begin(), strikes.end(), [](const std::string& a, const std::string& b) {
    const auto da = try_parse_strike_as_double(a);
    const auto db = try_parse_strike_as_double(b);
    if (da.has_value() && db.has_value()) {
      if (*da != *db) return *da < *db;
    } else if (da.has_value() != db.has_value()) {
      // Prefer numeric strikes first.
      return da.has_value();
    }
    return a < b;
  });

  std::cout << "\n=== OPTION CHAIN series=" << series << " strikes=" << strikes.size() << " ===\n";
  for (const auto& s : strikes) {
    auto it = strike_to_pair.find(s);
    if (it == strike_to_pair.end()) continue;
    print_strike_line(series, s, it->second);
  }
  std::cout << "=== END OPTION CHAIN ===\n\n";
}

static bool parse_instrument_name(const std::string& instrument,
                                  std::string& currency_out,
                                  std::string& expiry_out,
                                  std::string& strike_out,
                                  char& cp_out) {
  // Expected: BTC-25DEC25-100000-C
  // Some instruments could include decimals in strike; keep strike as string.
  std::vector<std::string> parts;
  parts.reserve(4);

  std::size_t start = 0;
  while (true) {
    auto pos = instrument.find('-', start);
    if (pos == std::string::npos) {
      parts.emplace_back(instrument.substr(start));
      break;
    }
    parts.emplace_back(instrument.substr(start, pos - start));
    start = pos + 1;
  }

  if (parts.size() != 4) return false;
  currency_out = parts[0];
  expiry_out = parts[1];
  strike_out = parts[2];
  if (parts[3].size() != 1) return false;
  cp_out = parts[3][0];
  if (cp_out != 'C' && cp_out != 'P') return false;
  return true;
}

static std::vector<BookLevel> parse_levels(const nlohmann::json& side) {
  std::vector<BookLevel> out;
  try {
    if (!side.is_array()) return out;
    out.reserve(side.size());
    for (const auto& lvl : side) {
      if (!lvl.is_array() || lvl.size() < 2) continue;
      const auto& p = lvl.at(0);
      const auto& a = lvl.at(1);
      if (!p.is_number() || !a.is_number()) continue;
      out.push_back(BookLevel{p.get<double>(), a.get<double>()});
    }
  } catch (...) {
    out.clear();
  }
  return out;
}

static std::optional<std::pair<double, double>> best_from_price_map(const std::unordered_map<double, double>& m, bool is_bid) {
  if (m.empty()) return std::nullopt;
  auto best_it = m.begin();
  for (auto it = m.begin(); it != m.end(); ++it) {
    if (is_bid) {
      if (it->first > best_it->first) best_it = it;
    } else {
      if (it->first < best_it->first) best_it = it;
    }
  }
  return std::make_pair(best_it->first, best_it->second);
}

static void apply_action_side(std::unordered_map<double, double>& side, const nlohmann::json& updates) {
  if (!updates.is_array()) return;
  for (const auto& lvl : updates) {
    if (!lvl.is_array() || lvl.size() < 3) continue;
    const auto& a = lvl.at(0);
    const auto& p = lvl.at(1);
    const auto& q = lvl.at(2);
    if (!a.is_string() || !p.is_number() || !q.is_number()) continue;
    const std::string action = a.get<std::string>();
    const double price = p.get<double>();
    const double amount = q.get<double>();
    if (action == "delete" || amount == 0.0) {
      side.erase(price);
    } else {
      side[price] = amount;
    }
  }
}

static bool update_orderbook_from_book_json(OrderBook& ob, const nlohmann::json& data) {
  bool changed = false;

  // Track timestamps and sequence ids when present.
  {
    std::optional<long long> ts;
    if (read_int64_field(data, "timestamp", ts)) changed |= set_if_changed_ll(ob.timestamp_ms, ts);
  }
  {
    std::optional<long long> cid;
    if (read_int64_field(data, "change_id", cid)) changed |= set_if_changed_ll(ob.change_id, cid);
  }

  // Deribit has two relevant book formats:
  // 1) book.<instrument>.<group>.<depth>.<interval>: bids/asks = [[price, amount], ...] (full snapshot to depth)
  // 2) book.<instrument>.<interval>: bids/asks = [[action, price, amount], ...] with type=snapshot/change
  const auto is_action_format = [&](const char* side_key) -> bool {
    if (!data.contains(side_key)) return false;
    const auto& side = data.at(side_key);
    if (!side.is_array() || side.empty()) return false;
    const auto& lvl = side.at(0);
    if (!lvl.is_array() || lvl.size() < 1) return false;
    return lvl.at(0).is_string();
  };

  const bool action_bids = is_action_format("bids");
  const bool action_asks = is_action_format("asks");
  const bool action_format = action_bids || action_asks;

  if (action_format) {
    std::string type;
    if (data.contains("type") && data.at("type").is_string()) {
      type = data.at("type").get<std::string>();
    }
    if (type == "snapshot") {
      if (!ob.bids_by_price.empty()) {
        ob.bids_by_price.clear();
        changed = true;
      }
      if (!ob.asks_by_price.empty()) {
        ob.asks_by_price.clear();
        changed = true;
      }
    }

    // Apply new/change/delete deltas.
    if (data.contains("bids")) {
      const std::size_t before = ob.bids_by_price.size();
      apply_action_side(ob.bids_by_price, data.at("bids"));
      changed |= (ob.bids_by_price.size() != before) || data.at("bids").size() > 0;
    }
    if (data.contains("asks")) {
      const std::size_t before = ob.asks_by_price.size();
      apply_action_side(ob.asks_by_price, data.at("asks"));
      changed |= (ob.asks_by_price.size() != before) || data.at("asks").size() > 0;
    }

    return changed;
  }

  // Grouped/depth-limited format: treat as full snapshot of the depth we asked for.
  if (data.contains("bids")) {
    auto lvls = parse_levels(data.at("bids"));
    std::unordered_map<double, double> rebuilt;
    rebuilt.reserve(lvls.size());
    for (const auto& l : lvls) rebuilt[l.price] = l.amount;
    if (rebuilt != ob.bids_by_price) {
      ob.bids_by_price = std::move(rebuilt);
      changed = true;
    }
  }
  if (data.contains("asks")) {
    auto lvls = parse_levels(data.at("asks"));
    std::unordered_map<double, double> rebuilt;
    rebuilt.reserve(lvls.size());
    for (const auto& l : lvls) rebuilt[l.price] = l.amount;
    if (rebuilt != ob.asks_by_price) {
      ob.asks_by_price = std::move(rebuilt);
      changed = true;
    }
  }

  return changed;
}

static bool update_from_ticker_json(OptionTicker& t, const nlohmann::json& data) {
  bool changed = false;

  t.has = true;

  // We source TOB from the order book. Ticker messages are used for IV.
  // Also: incremental_* feeds can omit fields; missing keys must not clear stored values.
  {
    std::optional<double> v;
    if (read_double_field(data, "bid_iv", v)) changed |= set_if_changed(t.bid_iv, v);
    if (read_double_field(data, "ask_iv", v)) changed |= set_if_changed(t.ask_iv, v);
    if (read_double_field(data, "mark_iv", v)) changed |= set_if_changed(t.mark_iv, v);
  }

  // Additional fields useful for USD conversion and later implied distribution work.
  {
    std::optional<double> v;
    if (read_double_field(data, "index_price", v)) changed |= set_if_changed(t.index_price, v);
    if (read_double_field(data, "underlying_price", v)) changed |= set_if_changed(t.underlying_price, v);
    if (read_double_field(data, "mark_price", v)) changed |= set_if_changed(t.mark_price, v);
  }

  {
    std::optional<long long> ts;
    if (read_int64_field(data, "timestamp", ts)) changed |= set_if_changed_ll(t.timestamp_ms, ts);
  }
  return changed;
}

static bool update_from_orderbook_snapshot_prices(OptionTicker& t, const nlohmann::json& snapshot) {
  // public/get_order_book result commonly includes index_price and (for options) underlying_price.
  // Treat absent keys as "no update".
  bool changed = false;
  t.has = true;

  {
    std::optional<double> v;
    if (read_double_field(snapshot, "index_price", v)) changed |= set_if_changed(t.index_price, v);
    if (read_double_field(snapshot, "underlying_price", v)) changed |= set_if_changed(t.underlying_price, v);
    if (read_double_field(snapshot, "mark_price", v)) changed |= set_if_changed(t.mark_price, v);
  }

  // Snapshot also carries timestamp; keep in sync when present.
  {
    std::optional<long long> ts;
    if (read_int64_field(snapshot, "timestamp", ts)) changed |= set_if_changed_ll(t.timestamp_ms, ts);
  }

  return changed;
}

static bool update_from_orderbook(OptionTicker& t, const OrderBook& ob) {
  bool changed = false;
  t.has = true;

  std::optional<double> bbp;
  std::optional<double> bba;
  if (auto best = best_from_price_map(ob.bids_by_price, /*is_bid*/ true); best.has_value()) {
    bbp = best->first;
    bba = best->second;
  }

  std::optional<double> bap;
  std::optional<double> baa;
  if (auto best = best_from_price_map(ob.asks_by_price, /*is_bid*/ false); best.has_value()) {
    bap = best->first;
    baa = best->second;
  }

  changed |= set_if_changed(t.best_bid_price, bbp);
  changed |= set_if_changed(t.best_bid_amount, bba);
  changed |= set_if_changed(t.best_ask_price, bap);
  changed |= set_if_changed(t.best_ask_amount, baa);
  changed |= set_if_changed_ll(t.timestamp_ms, ob.timestamp_ms);

  return changed;
}

static std::vector<std::string> get_instruments_for_series(websocket::stream<beast::ssl_stream<beast::tcp_stream>>& ws,
                                                           beast::flat_buffer& buffer,
                                                           const std::string& series,
                                                           const std::string& currency,
                                                           const std::string& expiry,
                                                           std::unordered_map<std::string, InstrumentMeta>& instrument_meta,
                                                           bool print_raw) {
  // Request: public/get_instruments
  // Params: currency, kind=option, expired=false
  nlohmann::json req;
  req["jsonrpc"] = "2.0";
  req["id"] = 1001;
  req["method"] = "public/get_instruments";
  req["params"] = {
      {"currency", currency},
      {"kind", "option"},
      {"expired", false},
  };

  ws.write(net::buffer(req.dump()));

  // Read until we get matching id.
  for (;;) {
    beast::error_code ec;
    ws.read(buffer, ec);
    if (ec) {
      throw beast::system_error{ec};
    }

    std::string text = beast::buffers_to_string(buffer.data());
    buffer.consume(buffer.size());

    if (print_raw) {
      // Keep stdout clean for NDJSON consumers.
      std::cerr << text << "\n";
    }

    nlohmann::json j;
    try {
      j = nlohmann::json::parse(text);
    } catch (...) {
      continue;
    }
    if (!j.is_object()) continue;

    if (j.contains("id") && j["id"].is_number_integer() && j["id"].get<long long>() == 1001) {
      if (!j.contains("result") || !j["result"].is_array()) {
        throw std::runtime_error("Deribit get_instruments: missing result array");
      }

      std::vector<std::string> instruments;
      instruments.reserve(j["result"].size());

      // Filter by exact series prefix in instrument_name: "BTC-25DEC25-"
      const std::string prefix = currency + "-" + expiry + "-";

      for (const auto& it : j["result"]) {
        if (!it.is_object()) continue;
        if (!(it.contains("instrument_name") && it["instrument_name"].is_string())) continue;
        const std::string name = it["instrument_name"].get<std::string>();
        if (name.rfind(prefix, 0) != 0) continue;

        // Make sure it parses into C/P format.
        std::string cur2, exp2, strike;
        char cp = '\0';
        if (!parse_instrument_name(name, cur2, exp2, strike, cp)) continue;
        if (cur2 != currency || exp2 != expiry) continue;

        // Capture metadata if present.
        InstrumentMeta meta;
        {
          std::optional<long long> ts;
          if (read_int64_field(it, "creation_timestamp", ts)) meta.creation_timestamp_ms = ts;
          if (read_int64_field(it, "expiration_timestamp", ts)) meta.expiration_timestamp_ms = ts;
        }
        meta.strike = get_optional_double(it, "strike");
        if (it.contains("option_type") && it.at("option_type").is_string()) {
          meta.option_type = it.at("option_type").get<std::string>();
        }
        instrument_meta[name] = std::move(meta);

        instruments.push_back(name);
      }

      if (instruments.empty()) {
        throw std::runtime_error("No Deribit option instruments found for series: " + series);
      }

      std::sort(instruments.begin(), instruments.end());
      instruments.erase(std::unique(instruments.begin(), instruments.end()), instruments.end());
      return instruments;
    }

    // Ignore other messages while waiting for response.
  }
}

static void handle_subscription_msg(const nlohmann::json& msg,
                                    const std::string& series,
                                    const std::optional<long long>& expiration_timestamp_ms,
                                    bool ndjson,
                                    std::unordered_map<std::string, StrikePair>& strike_to_pair,
                                    std::unordered_map<std::string, OrderBook>& instrument_to_orderbook) {
  if (!(msg.contains("method") && msg["method"].is_string())) return;
  if (msg["method"].get<std::string>() != "subscription") return;
  if (!(msg.contains("params") && msg["params"].is_object())) return;
  const auto& params = msg["params"];
  std::string channel;
  if (params.contains("channel") && params["channel"].is_string()) {
    channel = params["channel"].get<std::string>();
  }
  if (!(params.contains("data") && params["data"].is_object())) return;
  const auto& data = params["data"];

  if (!(data.contains("instrument_name") && data["instrument_name"].is_string())) return;
  const std::string instrument_name = data["instrument_name"].get<std::string>();

  std::string currency, expiry, strike;
  char cp = '\0';
  if (!parse_instrument_name(instrument_name, currency, expiry, strike, cp)) return;

  StrikePair& sp = strike_to_pair[strike];
  OptionTicker& t = (cp == 'C') ? sp.call : sp.put;

  bool changed = false;
  if (channel.rfind("book.", 0) == 0) {
    // 1) Update in-memory orderbook first.
    OrderBook& ob = instrument_to_orderbook[instrument_name];
    const bool ob_changed = update_orderbook_from_book_json(ob, data);
    // 2) Derive best bid/ask from stored orderbook.
    changed = update_from_orderbook(t, ob);
    // If we got a book message but it didn't materially change levels, avoid printing unless TOB changed.
    (void)ob_changed;
  } else {
    // incremental_ticker.* (and any future ticker.*) messages
    changed = update_from_ticker_json(t, data);
  }

  // Emit combined line per strike when values change.
  if (changed) {
    if (ndjson) {
      emit_deribit_strike_ndjson(series, expiration_timestamp_ms, strike, sp);
    } else {
      print_strike_line(series, strike, sp);
    }
  }
}

static void apply_snapshot_for_instrument(const nlohmann::json& snapshot,
                                          const std::string& series,
                                          std::unordered_map<std::string, StrikePair>& strike_to_pair,
                                          std::unordered_map<std::string, OrderBook>& instrument_to_orderbook) {
  if (!snapshot.is_object()) return;
  if (!(snapshot.contains("instrument_name") && snapshot["instrument_name"].is_string())) return;
  const std::string instrument_name = snapshot["instrument_name"].get<std::string>();

  std::string currency, expiry, strike;
  char cp = '\0';
  if (!parse_instrument_name(instrument_name, currency, expiry, strike, cp)) return;

  StrikePair& sp = strike_to_pair[strike];
  OptionTicker& t = (cp == 'C') ? sp.call : sp.put;

  // Store the snapshot into the orderbook store first.
  OrderBook& ob = instrument_to_orderbook[instrument_name];
  update_orderbook_from_book_json(ob, snapshot);

  // Capture snapshot-level pricing context (index/underlying/mark) when available.
  update_from_orderbook_snapshot_prices(t, snapshot);

  // During initial load we want to avoid printing partial/duplicate lines.
  // We'll print the full chain once after all snapshots are applied.
  (void)series;
  (void)strike;
  (void)sp;
  (void)update_from_orderbook(t, ob);
}

static nlohmann::json get_order_book_snapshot(websocket::stream<beast::ssl_stream<beast::tcp_stream>>& ws,
                                              beast::flat_buffer& buffer,
                                              long long req_id,
                                              const std::string& instrument_name,
                                              int depth,
                                              bool print_raw) {
  nlohmann::json req;
  req["jsonrpc"] = "2.0";
  req["id"] = req_id;
  req["method"] = "public/get_order_book";
  req["params"] = {
      {"instrument_name", instrument_name},
      {"depth", depth},
  };
  ws.write(net::buffer(req.dump()));

  for (;;) {
    beast::error_code ec;
    ws.read(buffer, ec);
    if (ec) {
      throw beast::system_error{ec};
    }

    std::string text = beast::buffers_to_string(buffer.data());
    buffer.consume(buffer.size());

    if (print_raw) {
      // Keep stdout clean for NDJSON consumers.
      std::cerr << text << "\n";
    }

    nlohmann::json j;
    try {
      j = nlohmann::json::parse(text);
    } catch (...) {
      continue;
    }
    if (!j.is_object()) continue;

    if (j.contains("id") && j["id"].is_number_integer() && j["id"].get<long long>() == req_id) {
      if (!j.contains("result") || !j["result"].is_object()) {
        throw std::runtime_error("Deribit get_order_book: missing result object");
      }
      return j["result"];
    }

    // While waiting for this response, we might receive other messages; ignore them here.
  }
}

void run_deribit_options_ticker_ws(const std::string& host,
                                  const std::string& port,
                                  const std::string& target,
                                  const std::string& series,
                                  std::uint32_t ping_seconds,
                                  bool tls_insecure,
                                  bool print_raw,
                                  bool ndjson) {
  std::string currency;
  std::string expiry;
  if (!parse_series(series, currency, expiry)) {
    throw std::runtime_error("Invalid --deribit-series format; expected like BTC-25DEC25");
  }

  std::signal(SIGINT, on_sigint_deribit);

  net::io_context ioc;

  ssl::context ctx{ssl::context::tls_client};
  ctx.set_default_verify_paths();

  if (!tls_insecure) {
    if (auto cafile = read_env_string("SSL_CERT_FILE"); cafile.has_value()) ctx.load_verify_file(*cafile);
    if (auto capath = read_env_string("SSL_CERT_DIR"); capath.has_value()) ctx.add_verify_path(*capath);

    // Best-effort: if the environment doesn't provide a CA bundle, try to load one
    // from the repo-local vcpkg installation (useful on Windows).
    try_load_windows_ca_bundle_from_vcpkg(ctx);

  #ifdef _WIN32
    // Prefer OS root store on Windows (OpenSSL doesn't use it by default).
    add_windows_root_certs_to_openssl_store(ctx);
  #endif
  }
  if (tls_insecure) {
    ctx.set_verify_mode(ssl::verify_none);
  } else {
    ctx.set_verify_mode(ssl::verify_peer);
  }

  tcp::resolver resolver{ioc};
  websocket::stream<beast::ssl_stream<beast::tcp_stream>> ws{ioc, ctx};

  if (!SSL_set_tlsext_host_name(ws.next_layer().native_handle(), host.c_str())) {
    beast::error_code ec{static_cast<int>(::ERR_get_error()), net::error::get_ssl_category()};
    throw beast::system_error{ec};
  }

  auto const results = resolver.resolve(host, port);
  beast::get_lowest_layer(ws).connect(results);
  ws.next_layer().handshake(ssl::stream_base::client);

  ws.set_option(websocket::stream_base::decorator(
      [](websocket::request_type& req) {
        req.set(beast::http::field::user_agent, std::string(BOOST_BEAST_VERSION_STRING) + " prediction/0.1");
      }));

  ws.handshake(host, target);

  (ndjson ? std::cerr : std::cout) << "Connected Deribit WSS: wss://" << host << target << "\n";
  (ndjson ? std::cerr : std::cout) << "Fetching instruments for series: " << series << "\n";

  beast::flat_buffer buffer;

  std::unordered_map<std::string, InstrumentMeta> instrument_meta;
  instrument_meta.reserve(2048);

  auto instruments = get_instruments_for_series(ws, buffer, series, currency, expiry, instrument_meta, print_raw);

  std::optional<long long> expiration_timestamp_ms;
  for (const auto& kv : instrument_meta) {
    if (kv.second.expiration_timestamp_ms.has_value()) {
      expiration_timestamp_ms = kv.second.expiration_timestamp_ms;
      break;
    }
  }

  std::unordered_map<std::string, StrikePair> strike_to_pair;
  strike_to_pair.reserve(512);

  std::unordered_map<std::string, OrderBook> instrument_to_orderbook;
  instrument_to_orderbook.reserve(static_cast<std::size_t>(instruments.size()) * 2);

  // 1) Snapshot first: fetch order books (depth 1) so we have immediate best bid/ask.
  //    This makes the stream behave like: snapshot -> incremental updates.
  long long snapshot_id = 3000;
  for (const auto& inst : instruments) {
    auto snap = get_order_book_snapshot(ws, buffer, snapshot_id++, inst, /*depth*/ 10, print_raw);
    apply_snapshot_for_instrument(snap, series, strike_to_pair, instrument_to_orderbook);
  }

  // Print the entire chain once after initial snapshots are loaded.
  if (!ndjson) {
    print_full_chain(series, strike_to_pair);
  } else {
    // Emit one strike event per strike for the initial snapshot state.
    std::vector<std::string> strikes;
    strikes.reserve(strike_to_pair.size());
    for (const auto& kv : strike_to_pair) strikes.push_back(kv.first);
    std::sort(strikes.begin(), strikes.end(), [](const std::string& a, const std::string& b) {
      const auto da = try_parse_strike_as_double(a);
      const auto db = try_parse_strike_as_double(b);
      if (da.has_value() && db.has_value()) {
        if (*da != *db) return *da < *db;
      } else if (da.has_value() != db.has_value()) {
        return da.has_value();
      }
      return a < b;
    });
    for (const auto& s : strikes) {
      auto it = strike_to_pair.find(s);
      if (it == strike_to_pair.end()) continue;
      emit_deribit_strike_ndjson(series, expiration_timestamp_ms, s, it->second);
    }
  }

  // 2) Subscribe for ongoing updates.
  // - book.* provides order book updates used to keep an in-memory orderbook up-to-date
  // - incremental_ticker.* provides IV fields (and also bid/ask when available)
  std::vector<std::string> channels;
  channels.reserve(instruments.size() * 2);
  for (const auto& inst : instruments) {
    // Deribit incremental orderbook channel: first message is type=snapshot, then type=change with [action, price, amount].
    channels.push_back("book." + inst + ".100ms");
    channels.push_back("incremental_ticker." + inst);
  }

  // Subscribe in batches to avoid oversized frames.
  constexpr std::size_t subscribe_batch = 200;
  auto batches = chunk_strings(channels, subscribe_batch);

  long long next_id = 2000;
  for (const auto& b : batches) {
    nlohmann::json sub;
    sub["jsonrpc"] = "2.0";
    sub["id"] = next_id++;
    sub["method"] = "public/subscribe";
    sub["params"] = {{"channels", b}};
    ws.write(net::buffer(sub.dump()));
  }

  (ndjson ? std::cerr : std::cout) << "Subscribed to " << channels.size() << " channels in " << batches.size() << " batch(es)\n";

  const auto ping_interval = std::chrono::seconds(ping_seconds);
  auto last_ping = std::chrono::steady_clock::now();

  constexpr auto read_tick = std::chrono::seconds(1);

  try {
    while (!g_stop_deribit.load()) {
      beast::get_lowest_layer(ws).expires_after(read_tick);

      beast::error_code ec;
      ws.read(buffer, ec);

      if (!ec) {
        std::string text = beast::buffers_to_string(buffer.data());
        buffer.consume(buffer.size());

        if (print_raw) {
          std::cerr << text << "\n";
          continue;
        }

        nlohmann::json j;
        try {
          j = nlohmann::json::parse(text);
        } catch (...) {
          continue;
        }

        if (j.is_object()) {
          handle_subscription_msg(j, series, expiration_timestamp_ms, ndjson, strike_to_pair, instrument_to_orderbook);
        }

        continue;
      }

      // Periodic deadline tick: no incoming message.
      if (ec == beast::error::timeout || ec == net::error::operation_aborted) {
        if (g_stop_deribit.load()) {
          break;
        }

        auto now = std::chrono::steady_clock::now();
        if (now - last_ping >= ping_interval) {
          beast::error_code ping_ec;
          ws.ping(websocket::ping_data{}, ping_ec);
          if (!ping_ec) {
            last_ping = now;
          }
        }

        continue;
      }

      if (ec == websocket::error::closed) {
        (ndjson ? std::cerr : std::cout) << "Websocket closed by server\n";
        break;
      }

      if (ec == net::error::eof || ec == net::error::connection_reset) {
        (ndjson ? std::cerr : std::cout) << "Websocket connection closed\n";
        break;
      }

      throw beast::system_error{ec};
    }
  } catch (const beast::system_error& e) {
    const auto ec = e.code();
    if (ec == websocket::error::closed || ec == net::error::eof || ec == net::error::connection_reset || ec == net::error::operation_aborted) {
      // Treat common disconnect/cancel cases as normal termination.
    } else {
      throw;
    }
  }

  beast::error_code close_ec;
  ws.close(websocket::close_code::normal, close_ec);
}
