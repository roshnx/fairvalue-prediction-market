#include "gamma_client.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/version.hpp>
#include <nlohmann/json.hpp>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#include <wincrypt.h>
#pragma comment(lib, "Crypt32.lib")
#endif

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
namespace ssl = net::ssl;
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

static std::string to_lower_copy(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return s;
}

static bool is_hex_0x_64(const std::string& s) {
  // websocket market ids look like: 0x + 64 hex chars.
  if (s.size() != 66) return false;
  if (!(s[0] == '0' && (s[1] == 'x' || s[1] == 'X'))) return false;
  for (std::size_t i = 2; i < s.size(); i++) {
    const unsigned char c = static_cast<unsigned char>(s[i]);
    if (!std::isxdigit(c)) return false;
  }
  return true;
}

static void collect_hex_market_ids_recursive(const nlohmann::json& j, std::vector<std::string>& out) {
  if (j.is_string()) {
    const auto& s = j.get_ref<const std::string&>();
    if (is_hex_0x_64(s)) {
      out.push_back(to_lower_copy(s));
    }
    return;
  }
  if (j.is_array()) {
    for (const auto& el : j) {
      collect_hex_market_ids_recursive(el, out);
    }
    return;
  }
  if (j.is_object()) {
    for (auto it = j.begin(); it != j.end(); ++it) {
      collect_hex_market_ids_recursive(it.value(), out);
    }
    return;
  }
}

static nlohmann::json parse_maybe_json_string(const nlohmann::json& v) {
  if (v.is_string()) {
    const auto& s = v.get_ref<const std::string&>();
    return nlohmann::json::parse(s);
  }
  return v;
}

static std::string normalize_number_token(std::string s) {
  // Remove commas and whitespace.
  s.erase(std::remove_if(s.begin(), s.end(), [](unsigned char c) {
            return c == ',' || std::isspace(c);
          }),
          s.end());
  return s;
}

static std::string extract_strike_from_text(const std::string& text) {
  // Best-effort heuristic for “strike” markets.
  // Common patterns:
  //   "... $100,000 ..."
  //   "... above 100000 ..."
  //   "bitcoin-above-100000-on-..."
  const auto grab_number_after = [&](std::size_t pos) -> std::string {
    while (pos < text.size() && std::isspace(static_cast<unsigned char>(text[pos]))) pos++;
    std::size_t start = pos;
    bool any = false;
    while (pos < text.size()) {
      const unsigned char c = static_cast<unsigned char>(text[pos]);
      if (std::isdigit(c) || c == ',' || c == '.') {
        any = true;
        pos++;
        continue;
      }
      break;
    }
    if (!any) return {};
    return normalize_number_token(text.substr(start, pos - start));
  };

  // $...
  if (auto p = text.find('$'); p != std::string::npos) {
    auto n = grab_number_after(p + 1);
    if (!n.empty()) return n;
  }

  // “above ...” / “below ...”
  {
    std::string lower = to_lower_copy(text);
    for (const char* kw : {"above", "below", "over", "under"}) {
      if (auto p = lower.find(kw); p != std::string::npos) {
        auto n = grab_number_after(p + std::strlen(kw));
        if (!n.empty()) return n;
      }
    }
  }

  // slug-like numbers
  {
    std::size_t best_start = std::string::npos;
    std::size_t best_len = 0;
    for (std::size_t i = 0; i < text.size(); i++) {
      if (!std::isdigit(static_cast<unsigned char>(text[i]))) continue;
      std::size_t j = i;
      while (j < text.size() && std::isdigit(static_cast<unsigned char>(text[j]))) j++;
      const std::size_t len = j - i;
      if (len >= 4 && len > best_len) {
        best_start = i;
        best_len = len;
      }
      i = j;
    }
    if (best_start != std::string::npos) {
      return text.substr(best_start, best_len);
    }
  }

  return {};
}

static std::string extract_ws_market_id(const nlohmann::json& m) {
  // Gamma payload shape can vary; try common keys that look like the websocket "market" value.
  // We expect a string like:  strike-channel messages show: market=0x...
  const char* keys[] = {"id", "market", "clobMarketId", "clob_market_id", "clobMarket", "clob_market"};
  for (const char* k : keys) {
    if (!m.contains(k)) continue;
    const auto& v = m[k];
    if (v.is_string()) {
      const auto& s = v.get_ref<const std::string&>();
      if (is_hex_0x_64(s)) {
        return to_lower_copy(s);
      }
    }
  }
  return {};
}

static std::vector<std::string> extract_ws_market_ids(const nlohmann::json& m) {
  std::vector<std::string> ids;
  collect_hex_market_ids_recursive(m, ids);
  if (ids.empty()) return ids;
  std::sort(ids.begin(), ids.end());
  ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
  return ids;
}

static std::string https_get_body(const std::string& host,
                                 const std::string& port,
                                 const std::string& target,
                                 bool tls_insecure) {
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
  beast::ssl_stream<beast::tcp_stream> stream{ioc, ctx};

  if (!SSL_set_tlsext_host_name(stream.native_handle(), host.c_str())) {
    beast::error_code ec{static_cast<int>(::ERR_get_error()), net::error::get_ssl_category()};
    throw beast::system_error{ec};
  }

  auto const results = resolver.resolve(host, port);
  beast::get_lowest_layer(stream).connect(results);

  stream.handshake(ssl::stream_base::client);

  http::request<http::empty_body> req{http::verb::get, target, 11};
  req.set(http::field::host, host);
  req.set(http::field::user_agent, std::string(BOOST_BEAST_VERSION_STRING) + " prediction/0.1");
  req.set(http::field::accept, "application/json");

  http::write(stream, req);

  beast::flat_buffer buffer;
  http::response<http::string_body> res;
  http::read(stream, buffer, res);

  beast::error_code ec;
  stream.shutdown(ec);
  if (ec == net::error::eof) {
    ec = {};
  }
  // Some servers close TLS without a close_notify; OpenSSL reports this as stream_truncated.
  // For a completed HTTPS response, it's safe to ignore.
  if (ec == ssl::error::stream_truncated) {
    ec = {};
  }
  if (ec && !tls_insecure) {
    throw beast::system_error{ec};
  }

  if (res.result_int() < 200 || res.result_int() >= 300) {
    throw std::runtime_error("Gamma HTTPS GET failed: HTTP " + std::to_string(res.result_int()));
  }

  return res.body();
}

std::vector<MarketTokenIds> fetch_event_markets_and_token_ids(const std::string& gamma_host,
                                                              const std::string& gamma_port,
                                                              const std::string& event_slug,
                                                              bool tls_insecure) {
  const std::string target = "/events?slug=" + event_slug;

  const std::string body = https_get_body(gamma_host, gamma_port, target, tls_insecure);
  auto json = nlohmann::json::parse(body);

  if (!json.is_array() || json.empty()) {
    throw std::runtime_error("Gamma /events returned empty array for slug='" + event_slug + "'");
  }

  const auto& event0 = json.at(0);
  if (!event0.contains("markets") || !event0["markets"].is_array()) {
    throw std::runtime_error("Gamma event payload missing markets[]");
  }

  std::vector<MarketTokenIds> out;
  for (const auto& m : event0["markets"]) {
    MarketTokenIds row;

    if (m.contains("slug") && m["slug"].is_string()) row.market_slug = m["slug"].get<std::string>();
    if (m.contains("groupItemTitle") && m["groupItemTitle"].is_string()) row.group_item_title = m["groupItemTitle"].get<std::string>();
    if (m.contains("question") && m["question"].is_string()) row.question = m["question"].get<std::string>();
    if (m.contains("conditionId") && m["conditionId"].is_string()) row.condition_id = m["conditionId"].get<std::string>();
    row.ws_market_id = extract_ws_market_id(m);
    row.ws_market_ids = extract_ws_market_ids(m);
    if (row.ws_market_id.empty() && !row.ws_market_ids.empty()) {
      row.ws_market_id = row.ws_market_ids.front();
    }

    // Strike is not a guaranteed Gamma field for all markets; infer it from text.
    if (!row.group_item_title.empty()) {
      row.strike = extract_strike_from_text(row.group_item_title);
    }
    if (row.strike.empty() && !row.question.empty()) {
      row.strike = extract_strike_from_text(row.question);
    }
    if (row.strike.empty() && !row.market_slug.empty()) {
      row.strike = extract_strike_from_text(row.market_slug);
    }

    if (!m.contains("outcomes") || !m.contains("clobTokenIds")) {
      continue;
    }

    nlohmann::json outcomes = parse_maybe_json_string(m["outcomes"]);
    nlohmann::json token_ids = parse_maybe_json_string(m["clobTokenIds"]);

    if (!outcomes.is_array() || !token_ids.is_array() || outcomes.size() != token_ids.size()) {
      continue;
    }

    int yes_idx = -1;
    int no_idx = -1;
    for (std::size_t i = 0; i < outcomes.size(); i++) {
      if (!outcomes[i].is_string()) continue;
      const std::string v = to_lower_copy(outcomes[i].get<std::string>());
      if (v == "yes") yes_idx = static_cast<int>(i);
      if (v == "no") no_idx = static_cast<int>(i);
    }

    if (yes_idx >= 0 && token_ids[yes_idx].is_string()) {
      row.yes_asset_id = token_ids[yes_idx].get<std::string>();
    }
    if (no_idx >= 0 && token_ids[no_idx].is_string()) {
      row.no_asset_id = token_ids[no_idx].get<std::string>();
    }

    out.push_back(std::move(row));
  }

  return out;
}
