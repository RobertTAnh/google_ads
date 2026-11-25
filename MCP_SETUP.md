# Google Ads — HTTP API + MCP (Claude Desktop & Antigravity)

Repo này có **hai lớp**:

1. **HTTP API trên Flask** (`/mcp/v1/...`) — triển khai trên Railway (hoặc máy local). Dùng credential Google Ads như app web (`GOOGLE_ADS_MCC_CONFIGS`, `google-ads.yaml`, …). Bảo vệ bằng **`MCP_API_KEY`**.
2. **MCP stdio (Python)** — thư mục `mcp_server/`. Chạy trên máy bạn; các tool MCP gọi HTTP tới URL ở (1). Claude Desktop / Antigravity chỉ cần cấu hình chạy `python -m mcp_server` với đúng biến môi trường.

Luồng: **Claude / Antigravity → MCP local → HTTPS → Flask `/mcp/v1` → Google Ads API.**

---

## 1. Cấu hình server (Railway / .env)

Thêm biến (chuỗi ngẫu nhiên đủ dài, ví dụ 32+ ký tự):

```env
MCP_API_KEY=thay-bang-secret-cua-ban
```

Deploy lại. Kiểm tra công khai (không cần key):

`GET https://<host-cua-ban>/mcp/v1/health`  
→ `"mcp_data_routes_enabled": true` khi `MCP_API_KEY` đã set.

Các route dữ liệu cần header:

- `X-MCP-API-Key: <MCP_API_KEY>`  
  hoặc  
- `Authorization: Bearer <MCP_API_KEY>`

Query thường dùng:

- **`date_range`** (GAQL `DURING`, chung cho các route metrics): `TODAY` | `YESTERDAY` | `LAST_7_DAYS` | `LAST_14_DAYS` | `LAST_30_DAYS`. Mặc định `YESTERDAY` nếu bỏ qua. (`TODAY` có thể chưa đủ số liệu cho đến cuối ngày — Google Ads cập nhật theo giờ.)
- **`start_date`** + **`end_date`** (tùy chọn, `YYYY-MM-DD`): khoảng tùy chỉnh qua GAQL `BETWEEN` — **ưu tiên hơn** `date_range` khi truyền đủ cả hai (không giới hạn độ dài phía app; Google Ads có thể từ chối khoảng quá dài).
- **`cpa`** trong JSON: `cost / conversions` khi có conversion; không có conversion thì `null`.

| Mục đích | Method | Path | Query |
|----------|--------|------|--------|
| Tài khoản con dưới MCC | GET | `/mcp/v1/child_accounts` | `mcc_id?` |
| Danh sách chiến dịch (metadata) | GET | `/mcp/v1/list_campaigns` | `customer_id`, `mcc_id?` |
| **Danh sách ad group** (metadata) | GET | `/mcp/v1/list_ad_groups` | `customer_id`, `mcc_id?`, `campaign_id?` |
| **Đọc copy RSA** (headlines/descriptions) | GET | `/mcp/v1/responsive_search_ads` | `customer_id`, `mcc_id?`, `ad_id?`, `ad_group_id?`, `campaign_id?` |
| **Target CPA / ROAS cấu hình** (bidding, không phải CPA thực tế) | GET | `/mcp/v1/campaign_bidding` | `customer_id`, `mcc_id?` |
| Metrics theo campaign (gộp kỳ + CPA) | GET | `/mcp/v1/campaign_performance` | `customer_id`, `mcc_id?`, `date_range?` |
| Metrics cấp tài khoản (gộp kỳ + CPA) | GET | `/mcp/v1/customer_performance` | `customer_id`, `mcc_id?`, `date_range?` |
| Keyword (gộp kỳ, mọi dòng có metrics) | GET | `/mcp/v1/keyword_performance` | `customer_id`, `mcc_id?`, `date_range?` hoặc `start_date`+`end_date` |
| Cụm từ tìm kiếm thực tế (gộp kỳ) | GET | `/mcp/v1/search_term_performance` | `customer_id`, `mcc_id?`, `date_range?` hoặc `start_date`+`end_date` |
| **Search term insights PMax** (gộp kỳ) | GET | `/mcp/v1/pmax_search_term_insights` | `customer_id`, `mcc_id?`, `campaign_id?`, `date_range?` hoặc `start_date`+`end_date` |
| Campaign + ngân sách ngày + metrics kỳ + CPA | GET | `/mcp/v1/campaign_budget_metrics` | `customer_id`, `mcc_id?`, `date_range?` |
| Quảng cáo (ad) + metrics kỳ | GET | `/mcp/v1/ad_performance` | `customer_id`, `mcc_id?`, `date_range?` hoặc `start_date`+`end_date` |
| Từ khóa phủ định (snapshot) | GET | `/mcp/v1/negative_keywords` | `customer_id`, `mcc_id?` (`date_range` không dùng) |
| **Trạng thái keyword + CPC tối đa + first-page bid** (snapshot) | GET | `/mcp/v1/keyword_status` | `customer_id`, `mcc_id?`, `ad_group_id?`, `campaign_id?` (`date_range` không dùng) |
| **Tạo campaign mới** (mutate) | POST | `/mcp/v1/create_campaign` | JSON body: `customer_id`, `campaign_type`, `campaign_name`, `daily_budget`, `keywords` hoặc `keywords_json`, … **SEARCH bidding**: `bidding_strategy` (`MANUAL_CPC` \| `MAXIMIZE_CLICKS` \| `MAXIMIZE_CONVERSIONS` \| `TARGET_CPA`), `max_cpc_ceiling` (trần CPC cho MAXIMIZE_CLICKS), `default_cpc` (chỉ MANUAL_CPC), `target_cpa` (TARGET_CPA) |
| **Thêm từ khóa phủ định** (mutate) | POST | `/mcp/v1/add_negative_keywords` | JSON: `customer_id`, `campaign_id`, `level` (`campaign` \| `ad_group`), `keywords` `[{text, match_type}]`, `ad_group_id?` (bắt buộc nếu level=ad_group), `mcc_id?` |
| **Thêm extension** (mutate, mọi cấp) | POST | `/mcp/v1/add_campaign_extensions` | JSON: `customer_id`, `level` (`customer` \| `campaign` \| `ad_group`), `campaign_id?`, `ad_group_id?`, `sitelinks?`, `callouts?` / `callouts_json?`, `structured_snippets?` / `structured_snippets_json?` (`[{header, values}]`, header EN/VI vd `Dịch vụ`, values 3–10 × ≤25 ký tự), `snippet_locale?` (`vi`\|`en`), `phone_number?`, `mcc_id?` |
| **Thêm ad group Search** vào campaign có sẵn (mutate) | POST | `/mcp/v1/add_ad_group` | JSON: `customer_id`, `campaign_id`, `ad_group_name`, `final_url`, `headlines` (≥3), `descriptions` (≥2), `keywords`, `default_cpc?` (chỉ MANUAL_CPC), `enable_ad_group?`, `mcc_id?` |
| **Cập nhật RSA** (mutate) | POST | `/mcp/v1/update_responsive_search_ad` | JSON: `customer_id`, `ad_group_id`, `ad_id`, `final_url?`, `headlines?` (≥3), `descriptions?` (≥2), `status?`, `mcc_id?` — copy qua `AdService.mutate_ads`; status qua `AdGroupAdService` |
| **Cập nhật ad group** (mutate) | POST | `/mcp/v1/update_ad_group` | JSON: `customer_id`, `ad_group_id`, `ad_group_name?`, `status?`, `default_cpc?` (chỉ MANUAL_CPC), `mcc_id?` |
| **Thêm keyword vào ad group có sẵn** (mutate) | POST | `/mcp/v1/add_keywords` | JSON: `customer_id`, `ad_group_id`, `keywords` `[{text, match_type?, cpc_bid?}]` hoặc `keywords_json`, `default_cpc?` (chỉ MANUAL_CPC), `mcc_id?` |
| **Xóa keyword** (mutate) | POST | `/mcp/v1/remove_keywords` | JSON: `customer_id`, `ad_group_id`, `keywords` `[{criterion_id?}]` hoặc `[{text, match_type?}]`, `mcc_id?` — `criterion_id` từ `/keyword_status` |
| **Cập nhật keyword bid/status** (mutate) | POST | `/mcp/v1/update_keyword_bids` | JSON: `customer_id`, `ad_group_id`, `keywords` `[{criterion_id?, text?, match_type?, cpc_bid?, status?}]`, `mcc_id?` — `criterion_id` từ `/keyword_status` |
| **Cập nhật campaign** (mutate) | POST | `/mcp/v1/update_campaign` | JSON: `customer_id`, `campaign_id`, `campaign_name?`, `status?` (`ENABLED` \| `PAUSED` \| `REMOVED`), `mcc_id?` — `REMOVED` = xóa vĩnh viễn |
| **Đổi ngân sách ngày campaign** (mutate) | POST | `/mcp/v1/update_campaign_budget` | JSON: `customer_id`, `campaign_id`, `daily_budget` (>0), `mcc_id?` |
| **Khám phá từ khóa mới** (Keyword Planner / GenerateKeywordIdeas) | GET hoặc POST | `/mcp/v1/generate_keyword_ideas` | `customer_id`, `keywords` (seed, CSV) hoặc `page_url`, `mcc_id?`, `language_id?` (mặc định `1040` VI), `location_ids?` (mặc định `2704` VN), `keyword_plan_network?`, `page_size?` |
| Nhóm quảng cáo + metrics kỳ | GET | `/mcp/v1/ad_group_performance` | `customer_id`, `mcc_id?`, `date_range?` |
| Quality score lịch sử (keyword) | GET | `/mcp/v1/keyword_quality_score` | `customer_id`, `mcc_id?`, `date_range?` |
| Đối tượng (audience) + metrics kỳ | GET | `/mcp/v1/audience_performance` | `customer_id`, `mcc_id?`, `date_range?` hoặc `start_date`+`end_date` |
| Asset (asset group) + metrics kỳ | GET | `/mcp/v1/asset_performance` | `customer_id`, `mcc_id?`, `date_range?` hoặc `start_date`+`end_date` |
| Lịch sử thay đổi (change_event) | GET | `/mcp/v1/change_history` | `customer_id`, `mcc_id?`, `date_range?` hoặc `start_date`+`end_date` (Google: ~30 ngày, GAQL LIMIT 10000) |
| **Auction Insights (Search)** | GET | `/mcp/v1/auction_insights` | `customer_id`, `mcc_id?`, `campaign_id?`, `date_range?` hoặc `start_date`+`end_date` |
| **Đề xuất (Recommendations)** | GET | `/mcp/v1/recommendations` | `customer_id`, `mcc_id?`, `campaign_id?`, `recommendation_type?`, `include_dismissed?` |
| **Điểm tối ưu hóa (Optimization score %)** | GET | `/mcp/v1/optimization_score` | `customer_id`, `mcc_id?`, `campaign_id?`, `include_paused?` (mặc định true) |
| **Bỏ qua đề xuất** (mutate) | POST | `/mcp/v1/dismiss_recommendations` | JSON: `customer_id`, `resource_names` `[]` hoặc `resource_name` / `recommendation_id`, `mcc_id?` |
| Tra MCC theo CID (chỉ map DB / ?mcc_id=) | GET | `/mcp/v1/resolve_mcc` | `customer_id`, `mcc_id?` |

`customer_id` / `mcc_id`: **10 chữ số** (có thể gõ dạng `123-456-7890`).

### Map CID → MCC (tự chọn MCC khi gọi MCP)

Khi server có **`DATABASE_URL`**, bảng `customer_mcc_map` lưu **CID tài khoản con → MCC**. Với mọi route MCP có `customer_id`, nếu **không** truyền `mcc_id` thì server sẽ:

1. Tra map trong DB  
2. Nếu không có → dùng **MCC mặc định** từ cấu hình (env / yaml)

Quản lý map: đăng nhập web → **Map CID → MCC** (`/cid-mcc-map`).

Khi server có `DATABASE_URL`, một luồng nền **`cid-mcc-sync`** (mặc định **mỗi 3600 giây**) lấy khóa Postgres advisory, rồi với **mỗi MCC** trong `GOOGLE_ADS_MCC_CONFIGS` (hoặc MCC mặc định từ yaml) gọi Google Ads API liệt kê tài khoản con: **chỉ upsert các CID đang bật**; sau đó **xóa** mọi dòng `customer_mcc_map` cùng `mcc_id` mà không còn trong lần quét (CID hết bật / biến mất khỏi cây MCC). **Label** tay trên web được giữ khi upsert. Biến môi trường:

- `CID_SYNC_ENABLED` — mặc định bật; đặt `0` / `false` / `off` để tắt.
- `CID_SYNC_INTERVAL_SECONDS` — mặc định `3600` (tối thiểu 60).

API kiểm tra (không dùng MCC mặc định): `GET /mcp/v1/resolve_mcc?customer_id=...` — tool MCP **`ads_resolve_mcc`**.

---

## 2. Cài dependency trên máy chạy MCP (local)

Từ thư mục repo:

```bash
pip install -r requirements.txt
```

Cần **Python 3.10+** (khớp với môi trường bạn dùng cho Claude / Antigravity).

---

## 3. Claude Desktop

File cấu hình (Windows):

`%APPDATA%\Claude\claude_desktop_config.json`  

(macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`)

Thêm (hoặc gộp vào `mcpServers`) mục ví dụ — **ưu tiên `run_mcp_stdio.py`** (không phụ thuộc `cwd`; tránh lỗi `No module named mcp_server`):

```json
{
  "mcpServers": {
    "google-ads-mcp": {
      "command": "C:\\Users\\Admin\\AppData\\Local\\Programs\\Python\\Python313\\python.exe",
      "args": ["D:\\1 Code App\\gg ads API\\run_mcp_stdio.py"],
      "env": {
        "GOOGLE_ADS_MCP_BASE_URL": "https://your-app.up.railway.app",
        "MCP_API_KEY": "thay-bang-secret-cua-ban"
      }
    }
  }
}
```

Mẫu đầy đủ: `claude_desktop_config.example.json` trong repo.

**Không** dùng `mcp-remote` + URL `https://.../mcp` — Railway chỉ có REST `/mcp/v1/...`, không có MCP Streamable HTTP.

Kiểm tra trước khi mở Claude:

```bash
pip install -r requirements.txt
python scripts/test_mcp_bridge.py
```

Cách cũ (vẫn được nếu set đúng `cwd`):

```json
"args": ["-m", "mcp_server"],
"cwd": "D:\\1 Code App\\gg ads API"
```

Khởi động lại Claude Desktop. Trong chat, thử nhờ Claude dùng **`ads_list_child_accounts`**, **`ads_campaign_performance`** (`date_range` = `LAST_7_DAYS` hoặc `LAST_30_DAYS`), **`ads_search_term_performance`** (Search), **`ads_pmax_search_term_insights`** (PMax), **`ads_campaign_budget_metrics`** với `customer_id` thật.

---

## 4. Google Antigravity

Antigravity hỗ trợ thêm MCP server qua UI (MCP Store / cấu hình MCP tùy chỉnh — tên menu có thể đổi theo phiên bản). Nguyên tắc giống Claude Desktop:

- **Command:** `python` (hoặc đường dẫn đầy đủ tới `python.exe` nếu cần)
- **Arguments:** `-m`, `mcp_server`
- **Working directory:** thư mục gốc của repo này
- **Environment variables:**
  - `GOOGLE_ADS_MCP_BASE_URL` = URL gốc app (không có `/` cuối)
  - `MCP_API_KEY` = cùng giá trị với server

Sau khi lưu, mở lại phiên / agent và kiểm tra các tool tên `ads_*`.

Nếu Antigravity chỉ liệt kê MCP từ “store” chính thức: bạn vẫn có thể dùng **chỉ HTTP** từ extension/script riêng; còn khi có tùy chọn “Custom MCP” / “Add server”, dùng đúng block trên.

---

## 5. Tuỳ chọn: chỉ dùng HTTP (không cài MCP Python)

Một số client có MCP **`@modelcontextprotocol/server-fetch`** hoặc tool HTTP tương đương — khi đó cấu hình base URL và header `X-MCP-API-Key` rồi gọi trực tiếp các path `/mcp/v1/...`. Cách **`python -m mcp_server`** ổn định hơn vì có **tên tool + mô tả** rõ ràng cho model.

---

## 6. Bảo mật

- Không commit `MCP_API_KEY` lên git; chỉ đặt trên Railway và env local MCP.
- Luôn **HTTPS** cho production.
- Nếu lộ key: đổi `MCP_API_KEY` trên server và cập nhật lại mọi máy cấu hình MCP.
