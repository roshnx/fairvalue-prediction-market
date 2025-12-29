#include "ws_market_client.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/version.hpp>
#include <boost/beast/websocket.hpp>
#include <nlohmann/json.hpp>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#include <wincrypt.h>
#pragma comment(lib, "Crypt32.lib")
#endif

namespace beast = boost::beast;
namespace net = boost::asio;
namespace ssl = net::ssl;
namespace websocket = beast::websocket;
using tcp = net::ip::tcp;

static std::optional<std::string> read_env_string(const char* name) {
#ifdef _WIN32
  char* buf = nullptr;
  std::size_t len = 0;
  if (_dupenv_s(&buf, &len, name) != 0 || !buf) {
    return std::nullopt;
  }
  std::string s(buf);
  std::free(buf);
  if (s.empty()) return std::nullopt;
  return s;
#else
  if (const char* v = std::getenv(name)) {
    if (*v) return std::string(v);
  }
  return std::nullopt;
#endif
}

static std::atomic<bool> g_stop{false};
static bool g_ndjson = false;
static std::string g_event_slug;

static long long now_ms_utc() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

#ifdef _WIN32
static void add_windows_root_certs_to_openssl_store(ssl::context& ctx) {
  X509_STORE* store = SSL_CTX_get_cert_store(ctx.native_handle());
  if (!store) return;

  const auto load_from_store = [&](DWORD store_location) {
    HCERTSTORE hStore = CertOpenStore(CERT_STORE_PROV_SYSTEM_W,
                                      0,
                                      0,
                                      store_location | CERT_STORE_READONLY_FLAG,
                                      L"ROOT");
    if (!hStore) return;

    PCCERT_CONTEXT pContext = nullptr;
    while ((pContext = CertEnumCertificatesInStore(hStore, pContext)) != nullptr) {
      const unsigned char* encoded = pContext->pbCertEncoded;
      X509* x509 = d2i_X509(nullptr, &encoded, static_cast<long>(pContext->cbCertEncoded));
      if (!x509) {
        ERR_clear_error();
        continue;
      }

      if (X509_STORE_add_cert(store, x509) != 1) {
        const unsigned long err = ERR_peek_last_error();
        const int reason = static_cast<int>(ERR_GET_REASON(err));
        if (reason == X509_R_CERT_ALREADY_IN_HASH_TABLE) {
          ERR_clear_error();
        }
      }

      X509_free(x509);
    }

    CertCloseStore(hStore, 0);
  };

  load_from_store(CERT_SYSTEM_STORE_CURRENT_USER);
  load_from_store(CERT_SYSTEM_STORE_LOCAL_MACHINE);
}
#endif

static void on_sigint(int) {
  g_stop.store(true);
}

static std::vector<std::vector<std::string>> chunk_ids(const std::vector<std::string>& ids, std::size_t chunk_size) {
  std::vector<std::vector<std::string>> chunks;
  if (chunk_size == 0) return chunks;
  chunks.reserve((ids.size() + chunk_size - 1) / chunk_size);
  for (std::size_t i = 0; i < ids.size(); i += chunk_size) {
    std::size_t n = std::min(chunk_size, ids.size() - i);
    chunks.emplace_back(ids.begin() + static_cast<std::ptrdiff_t>(i), ids.begin() + static_cast<std::ptrdiff_t>(i + n));
  }
  return chunks;
}

static std::string json_id_to_string(const nlohmann::json& v) {
  if (v.is_string()) return v.get<std::string>();
  if (v.is_number_integer()) return std::to_string(v.get<long long>());
  if (v.is_number_unsigned()) return std::to_string(v.get<unsigned long long>());
  // If it's something else (object/array/float), we don't try to coerce.
  return {};
}

static bool parse_level_price_size(const nlohmann::json& level, double& price, double& size) {
  try {
    if (level.is_array() && level.size() >= 2) {
      const auto& p = level.at(0);
      const auto& s = level.at(1);
      if (p.is_number()) price = p.get<double>();
      else if (p.is_string()) price = std::stod(p.get<std::string>());
      else return false;

      if (s.is_number()) size = s.get<double>();
      else if (s.is_string()) size = std::stod(s.get<std::string>());
      else return false;

      return true;
    }

    if (level.is_object()) {
      if (!level.contains("price") || !level.contains("size")) return false;
      const auto& p = level.at("price");
      const auto& s = level.at("size");

      if (p.is_number()) price = p.get<double>();
      else if (p.is_string()) price = std::stod(p.get<std::string>());
      else return false;

      if (s.is_number()) size = s.get<double>();
      else if (s.is_string()) size = std::stod(s.get<std::string>());
      else return false;

      return true;
    }
  } catch (...) {
  }
  return false;
}

struct TobSide {
  double bid_px = std::numeric_limits<double>::quiet_NaN();
  double bid_sz = 0.0;
  double ask_px = std::numeric_limits<double>::quiet_NaN();
  double ask_sz = 0.0;
  bool has_bid = false;
  bool has_ask = false;
};

struct TobStrike {
  TobSide yes;
  TobSide no;
};

struct BookState {
  std::map<double, double, std::greater<double>> bids; // BUY side
  std::map<double, double> asks;                       // SELL side
};

static void print_tob_line(const std::string& strike, const TobStrike& tob);

static bool tob_side_equal(const TobSide& a, const TobSide& b) {
  if (a.has_bid != b.has_bid) return false;
  if (a.has_bid) {
    if (a.bid_px != b.bid_px) return false;
    if (a.bid_sz != b.bid_sz) return false;
  }

  if (a.has_ask != b.has_ask) return false;
  if (a.has_ask) {
    if (a.ask_px != b.ask_px) return false;
    if (a.ask_sz != b.ask_sz) return false;
  }

  return true;
}

static bool tob_strike_equal(const TobStrike& a, const TobStrike& b) {
  return tob_side_equal(a.yes, b.yes) && tob_side_equal(a.no, b.no);
}

static bool parse_double_from_json_string(const nlohmann::json& v, double& out) {
  try {
    if (v.is_number()) {
      out = v.get<double>();
      return true;
    }
    if (v.is_string()) {
      out = std::stod(v.get<std::string>());
      return true;
    }
  } catch (...) {
  }
  return false;
}

static std::string normalize_side(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return s;
}

static void rebuild_book_state_from_snapshot(const nlohmann::json& j, BookState& st) {
  st.bids.clear();
  st.asks.clear();

  auto fill_side = [&](const nlohmann::json& arr, bool is_bid) {
    if (!arr.is_array()) return;
    for (const auto& lvl : arr) {
      double px = 0.0;
      double sz = 0.0;
      if (!parse_level_price_size(lvl, px, sz)) continue;
      if (sz <= 0.0) continue;
      if (is_bid) st.bids[px] = sz; else st.asks[px] = sz;
    }
  };

  if (j.contains("bids")) fill_side(j["bids"], true);
  if (j.contains("asks")) fill_side(j["asks"], false);
  if (j.contains("buys")) fill_side(j["buys"], true);
  if (j.contains("sells")) fill_side(j["sells"], false);
}

static void apply_price_level_update(BookState& st, const std::string& side_raw, double price, double size) {
  const std::string side = normalize_side(side_raw);
  const bool is_buy = (side == "BUY");
  const bool is_sell = (side == "SELL");
  if (!is_buy && !is_sell) return;
  if (is_buy) {
    if (size <= 0.0) st.bids.erase(price);
    else st.bids[price] = size;
  } else {
    if (size <= 0.0) st.asks.erase(price);
    else st.asks[price] = size;
  }
}

static void apply_last_trade_to_book_best_effort(BookState& st, const std::string& side_raw, double price, double size) {
  // Best-effort: trade message doesn't include post-trade aggregate size.
  // If taker BUY, it consumes resting SELL (asks). If taker SELL, it consumes resting BUY (bids).
  if (size <= 0.0) return;
  const std::string side = normalize_side(side_raw);
  if (side == "BUY") {
    auto it = st.asks.find(price);
    if (it == st.asks.end()) return;
    it->second = std::max(0.0, it->second - size);
    if (it->second <= 0.0) st.asks.erase(it);
  } else if (side == "SELL") {
    auto it = st.bids.find(price);
    if (it == st.bids.end()) return;
    it->second = std::max(0.0, it->second - size);
    if (it->second <= 0.0) st.bids.erase(it);
  }
}

static void set_side_tob_from_book(const BookState& st, TobSide& side) {
  if (!st.bids.empty()) {
    side.bid_px = st.bids.begin()->first;
    side.bid_sz = st.bids.begin()->second;
    side.has_bid = true;
  } else {
    side.has_bid = false;
    side.bid_px = std::numeric_limits<double>::quiet_NaN();
    side.bid_sz = 0.0;
  }

  if (!st.asks.empty()) {
    side.ask_px = st.asks.begin()->first;
    side.ask_sz = st.asks.begin()->second;
    side.has_ask = true;
  } else {
    side.has_ask = false;
    side.ask_px = std::numeric_limits<double>::quiet_NaN();
    side.ask_sz = 0.0;
  }
}

static bool update_tob_for_asset_no_print(const std::string& asset_id,
                                          const std::unordered_map<std::string, std::string>* asset_id_to_strike,
                                          const std::unordered_map<std::string, std::string>* asset_id_to_outcome,
                                          const std::unordered_map<std::string, BookState>& asset_to_book,
                                          std::unordered_map<std::string, TobStrike>& strike_to_tob,
                                          std::string* out_strike) {
  if (out_strike) out_strike->clear();
  if (!asset_id_to_strike || !asset_id_to_outcome) return false;

  auto itS = asset_id_to_strike->find(asset_id);
  if (itS == asset_id_to_strike->end() || itS->second.empty()) return false;
  const std::string& strike = itS->second;
  if (out_strike) *out_strike = strike;

  auto itO = asset_id_to_outcome->find(asset_id);
  if (itO == asset_id_to_outcome->end()) return false;
  const std::string& outcome = itO->second;
  if (outcome != "YES" && outcome != "NO") return false;

  auto itB = asset_to_book.find(asset_id);
  if (itB == asset_to_book.end()) return false;

  TobStrike& tob = strike_to_tob[strike];
  TobStrike before = tob;
  TobSide& side = (outcome == "YES") ? tob.yes : tob.no;
  set_side_tob_from_book(itB->second, side);

  return !tob_strike_equal(before, tob);
}

struct OrderBookManager {
  std::unordered_map<std::string, BookState>& asset_to_book;
  std::unordered_map<std::string, TobStrike>& strike_to_tob;
  std::unordered_set<std::string>& seeded_assets;
  const std::unordered_map<std::string, std::string>* asset_id_to_strike;
  const std::unordered_map<std::string, std::string>* asset_id_to_outcome;
  bool allow_book_seeding = false;

  void on_book(const nlohmann::json& j, const std::string& asset_id) {
    if (!allow_book_seeding) return;
    // Only use the first snapshot per asset_id to seed the in-memory orderbook.
    // After that, we rely on price_change/last_trade updates to mutate the existing book.
    if (seeded_assets.find(asset_id) != seeded_assets.end()) return;

    BookState& st = asset_to_book[asset_id];
    rebuild_book_state_from_snapshot(j, st);
    seeded_assets.insert(asset_id);
    // seed/refresh TOB in-memory (no printing here)
    update_tob_for_asset_no_print(asset_id, asset_id_to_strike, asset_id_to_outcome, asset_to_book, strike_to_tob, nullptr);
  }

  void on_price_change_entry(const std::string& asset_id, const std::string& side, double px, double sz) {
    if (seeded_assets.find(asset_id) == seeded_assets.end()) return;
    BookState& st = asset_to_book[asset_id];
    apply_price_level_update(st, side, px, sz);
    update_tob_for_asset_no_print(asset_id, asset_id_to_strike, asset_id_to_outcome, asset_to_book, strike_to_tob, nullptr);
  }

  void on_last_trade_price(const std::string& asset_id, const std::string& side, double px, double sz) {
    if (seeded_assets.find(asset_id) == seeded_assets.end()) return;
    BookState& st = asset_to_book[asset_id];
    apply_last_trade_to_book_best_effort(st, side, px, sz);
    update_tob_for_asset_no_print(asset_id, asset_id_to_strike, asset_id_to_outcome, asset_to_book, strike_to_tob, nullptr);
  }
};

static void print_tob_line(const std::string& strike, const TobStrike& tob) {
  if (g_ndjson) {
    const auto mid = [](const TobSide& s) -> std::optional<double> {
      if (!s.has_bid || !s.has_ask) return std::nullopt;
      if (s.bid_px > s.ask_px) return std::nullopt;
      return 0.5 * (s.bid_px + s.ask_px);
    };

    nlohmann::json ev;
    ev["type"] = "polymarket.tob";
    ev["ts_ms"] = now_ms_utc();
    ev["event_slug"] = g_event_slug;
    ev["strike"] = strike;

    ev["yes_bid"] = tob.yes.has_bid ? nlohmann::json(tob.yes.bid_px) : nlohmann::json(nullptr);
    ev["yes_ask"] = tob.yes.has_ask ? nlohmann::json(tob.yes.ask_px) : nlohmann::json(nullptr);
    ev["yes_bid_sz"] = tob.yes.has_bid ? nlohmann::json(tob.yes.bid_sz) : nlohmann::json(nullptr);
    ev["yes_ask_sz"] = tob.yes.has_ask ? nlohmann::json(tob.yes.ask_sz) : nlohmann::json(nullptr);
    if (auto m = mid(tob.yes); m.has_value()) ev["yes_mid"] = *m; else ev["yes_mid"] = nullptr;

    ev["no_bid"] = tob.no.has_bid ? nlohmann::json(tob.no.bid_px) : nlohmann::json(nullptr);
    ev["no_ask"] = tob.no.has_ask ? nlohmann::json(tob.no.ask_px) : nlohmann::json(nullptr);
    ev["no_bid_sz"] = tob.no.has_bid ? nlohmann::json(tob.no.bid_sz) : nlohmann::json(nullptr);
    ev["no_ask_sz"] = tob.no.has_ask ? nlohmann::json(tob.no.ask_sz) : nlohmann::json(nullptr);
    if (auto m = mid(tob.no); m.has_value()) ev["no_mid"] = *m; else ev["no_mid"] = nullptr;

    std::cout << ev.dump() << "\n";
    return;
  }

  const auto print_side = [](const char* label, const TobSide& s) {
    std::cout << " " << label << " bid=";
    if (s.has_bid) std::cout << s.bid_px << "@" << s.bid_sz; else std::cout << "-";
    std::cout << " ask=";
    if (s.has_ask) std::cout << s.ask_px << "@" << s.ask_sz; else std::cout << "-";
  };

  std::cout << "strike=" << strike;
  print_side("YES", tob.yes);
  print_side("NO", tob.no);
  std::cout << "\n";
}

static void print_event_summary(const std::string& text,
                                const std::unordered_map<std::string, std::string>* asset_id_to_strike,
                                const std::unordered_map<std::string, std::string>* asset_id_to_outcome,
                                std::unordered_map<std::string, BookState>& asset_to_book,
                                std::unordered_set<std::string>& seeded_assets,
                                std::unordered_map<std::string, TobStrike>& strike_to_tob,
                                bool allow_book_seeding) {
  try {
    auto j = nlohmann::json::parse(text);
    OrderBookManager ob{asset_to_book, strike_to_tob, seeded_assets, asset_id_to_strike, asset_id_to_outcome, allow_book_seeding};

    const auto handle_one = [&](const nlohmann::json& msg) {
      if (!msg.is_object()) return;

      // Some servers emit book snapshots as a top-level "type" message (no "event_type").
      // We only use snapshots for seeding (and only on the first received message).
      if (allow_book_seeding && msg.contains("type") && msg["type"].is_string()) {
        const bool looks_like_snapshot = msg.contains("bids") || msg.contains("asks") || msg.contains("buys") || msg.contains("sells");
        if (looks_like_snapshot && msg.contains("asset_id")) {
          const std::string asset_id = json_id_to_string(msg["asset_id"]);
          if (!asset_id.empty()) {
            ob.on_book(msg, asset_id);
          }
          return;
        }
      }

      if (!(msg.contains("event_type") && msg["event_type"].is_string())) return;
      const std::string event_type = msg["event_type"].get<std::string>();

      // Handle order book snapshots/updates.
      if (event_type == "book") {
        if (!allow_book_seeding) return;
        if (!msg.contains("asset_id")) return;
        const std::string asset_id = json_id_to_string(msg["asset_id"]);
        if (asset_id.empty()) return;
        ob.on_book(msg, asset_id);
        return;
      }

      if (event_type == "price_change" || event_type == "price_update") {
        // A single price_change message can contain multiple updates for the same strike (YES+NO).
        // Batch updates and print each strike at most once per message.
        std::unordered_map<std::string, TobStrike> before_by_strike;
        before_by_strike.reserve(8);

        const auto capture_before = [&](const std::string& asset_id) {
          if (!asset_id_to_strike) return;
          auto itS = asset_id_to_strike->find(asset_id);
          if (itS == asset_id_to_strike->end() || itS->second.empty()) return;
          const std::string& strike = itS->second;
          if (before_by_strike.find(strike) != before_by_strike.end()) return;
          auto itT = strike_to_tob.find(strike);
          before_by_strike.emplace(strike, itT == strike_to_tob.end() ? TobStrike{} : itT->second);
        };

        // New schema (post-2025-09-15): price_changes[] with per-change asset_id/price/size/side.
        if (msg.contains("price_changes") && msg["price_changes"].is_array()) {
          for (const auto& ch : msg["price_changes"]) {
            if (!ch.is_object()) continue;
            if (!ch.contains("asset_id") || !ch.contains("price") || !ch.contains("size") || !ch.contains("side")) continue;
            const std::string asset_id = json_id_to_string(ch["asset_id"]);
            if (asset_id.empty()) continue;

            capture_before(asset_id);

            if (!ch["side"].is_string()) continue;
            const std::string side = ch["side"].get<std::string>();
            double px = 0.0;
            double sz = 0.0;
            if (!parse_double_from_json_string(ch["price"], px)) continue;
            if (!parse_double_from_json_string(ch["size"], sz)) continue;

            ob.on_price_change_entry(asset_id, side, px, sz);
          }
        }
        // Legacy schema: root asset_id + changes[]
        else if (msg.contains("asset_id") && msg.contains("changes") && msg["changes"].is_array()) {
          const std::string asset_id = json_id_to_string(msg["asset_id"]);
          if (!asset_id.empty()) {
            capture_before(asset_id);
            for (const auto& ch : msg["changes"]) {
              if (!ch.is_object()) continue;
              if (!ch.contains("price") || !ch.contains("size") || !ch.contains("side")) continue;
              if (!ch["side"].is_string()) continue;
              const std::string side = ch["side"].get<std::string>();
              double px = 0.0;
              double sz = 0.0;
              if (!parse_double_from_json_string(ch["price"], px)) continue;
              if (!parse_double_from_json_string(ch["size"], sz)) continue;

              ob.on_price_change_entry(asset_id, side, px, sz);
            }
          }
        }

        for (const auto& kv : before_by_strike) {
          auto itNow = strike_to_tob.find(kv.first);
          if (itNow == strike_to_tob.end()) continue;
          if (!tob_strike_equal(kv.second, itNow->second)) {
            print_tob_line(itNow->first, itNow->second);
          }
        }
        return;
      }

      if (event_type == "last_trade_price") {
        if (!(msg.contains("asset_id") && msg.contains("price") && msg.contains("size") && msg.contains("side"))) return;
        const std::string asset_id = json_id_to_string(msg["asset_id"]);
        if (asset_id.empty() || !msg["side"].is_string()) return;

        std::string strike;
        TobStrike before;
        bool have_before = false;
        if (asset_id_to_strike) {
          auto itS = asset_id_to_strike->find(asset_id);
          if (itS != asset_id_to_strike->end() && !itS->second.empty()) {
            strike = itS->second;
            auto itT = strike_to_tob.find(strike);
            before = (itT == strike_to_tob.end()) ? TobStrike{} : itT->second;
            have_before = true;
          }
        }

        double px = 0.0;
        double sz = 0.0;
        if (!parse_double_from_json_string(msg["price"], px)) px = 0.0;
        if (!parse_double_from_json_string(msg["size"], sz)) sz = 0.0;
        if (sz > 0.0) {
          ob.on_last_trade_price(asset_id, msg["side"].get<std::string>(), px, sz);
        }

        if (!have_before || strike.empty()) return;
        auto itNow = strike_to_tob.find(strike);
        if (itNow == strike_to_tob.end()) return;
        if (!tob_strike_equal(before, itNow->second)) {
          print_tob_line(itNow->first, itNow->second);
        }
        return;
      }

      // Ignore other events.
    };

    // Initial snapshot often arrives as an array of book objects.
    if (j.is_array()) {
      for (const auto& e : j) {
        handle_one(e);
      }
      return;
    }
    handle_one(j);
    return;
  } catch (...) {
  }
  // Ignore parse errors / non-json keepalive.
}

void run_market_ws(const std::string& host,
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
                   bool ndjson) {
  if (asset_ids.empty()) {
    throw std::runtime_error("No asset_ids to subscribe to");
  }

  g_ndjson = ndjson;
  g_event_slug = event_slug;

  std::signal(SIGINT, on_sigint);

  net::io_context ioc;

  ssl::context ctx{ssl::context::tls_client};
  ctx.set_default_verify_paths();

  if (!tls_insecure) {
    if (auto cafile = read_env_string("SSL_CERT_FILE"); cafile.has_value()) ctx.load_verify_file(*cafile);
    if (auto capath = read_env_string("SSL_CERT_DIR"); capath.has_value()) ctx.add_verify_path(*capath);

#ifdef _WIN32
    // OpenSSL on Windows often doesn't see the OS cert store.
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

  // We'll manage read deadlines ourselves to support periodic application-level "PING".
  ws.set_option(websocket::stream_base::decorator(
      [](websocket::request_type& req) {
        req.set(beast::http::field::user_agent, std::string(BOOST_BEAST_VERSION_STRING) + " prediction/0.1");
      }));

  ws.handshake(host, target);

  auto batches = chunk_ids(asset_ids, batch_size);

// Initial subscribe message.
{
    nlohmann::json msg;
    msg["assets_ids"] = batches.front();
    msg["type"] = "market";
    const std::string payload = msg.dump();


    ws.write(net::buffer(payload));
}

  // Remaining batches.
  for (std::size_t i = 1; i < batches.size(); i++) {
    nlohmann::json msg;
    msg["assets_ids"] = batches[i];
    msg["operation"] = "subscribe";
    ws.write(net::buffer(msg.dump()));
  }

  (ndjson ? std::cerr : std::cout) << "Subscribed to " << asset_ids.size() << " asset_ids in " << batches.size() << " batch(es)" << "\n";

  const auto ping_interval = std::chrono::seconds(ping_seconds);
  auto last_ping = std::chrono::steady_clock::now();

  constexpr auto read_tick = std::chrono::seconds(1);

  beast::flat_buffer buffer;

  std::unordered_map<std::string, TobStrike> strike_to_tob;
  std::unordered_map<std::string, BookState> asset_to_book;
  std::unordered_set<std::string> seeded_assets;
  bool first_message = true;

  try {
    while (!g_stop.load()) {
      beast::get_lowest_layer(ws).expires_after(read_tick);

      beast::error_code ec;
      std::size_t n = ws.read(buffer, ec);

    if (!ec) {
      (void)n;
      std::string text = beast::buffers_to_string(buffer.data());
      buffer.consume(buffer.size());

      if (print_raw) {
        (g_ndjson ? std::cerr : std::cout) << text << "\n";
      } else {
        // Structure:
        // 1) First received message seeds the in-memory orderbooks (no printing).
        // 2) After that, price_change/last_trade_price update and print TOB.
        print_event_summary(text, asset_id_to_strike, asset_id_to_outcome, asset_to_book, seeded_assets, strike_to_tob, first_message);
        first_message = false;
      }

      continue;
    }

    // Periodic deadline tick: no incoming message.
    if (ec == beast::error::timeout || ec == net::error::operation_aborted) {
      if (g_stop.load()) {
        break;
      }
      auto now = std::chrono::steady_clock::now();
      if (now - last_ping >= ping_interval) {
        beast::error_code ping_ec;
        ws.write(net::buffer(std::string("PING")), ping_ec);
        if (!ping_ec) {
          last_ping = now;
        }
      }

      continue;
    }

    if (ec == websocket::error::closed) {
      std::cout << "Websocket closed by server\n";
      break;
    }

    if (ec == net::error::eof || ec == net::error::connection_reset || ec == ssl::error::stream_truncated) {
      std::cout << "Websocket connection closed\n";
      break;
    }

      // Other IO/TLS errors.
      throw beast::system_error{ec};
    }
  } catch (const beast::system_error& e) {
    const auto ec = e.code();
    if (ec == websocket::error::closed || ec == net::error::eof || ec == net::error::connection_reset || ec == net::error::operation_aborted || ec == ssl::error::stream_truncated) {
      // Treat common disconnect/cancel cases as normal termination.
    } else {
      throw;
    }
  }

  beast::error_code ec;
  ws.close(websocket::close_code::normal, ec);
}
