"""
MCP (stdio) — gọi HTTP API Flask `/mcp/v1/*` đã bật MCP_API_KEY.

Chạy từ thư mục gốc repo:
  python -m mcp_server

Biến môi trường:
  GOOGLE_ADS_MCP_BASE_URL  ví dụ https://your-app.up.railway.app  (không có / cuối)
  MCP_API_KEY              trùng với MCP_API_KEY trên server Flask

Kỳ báo cáo:
  date_range: TODAY | YESTERDAY | LAST_7_DAYS | LAST_14_DAYS | LAST_30_DAYS
  hoặc start_date + end_date (YYYY-MM-DD) — ưu tiên hơn date_range
"""

from __future__ import annotations

import json
import os
from typing import Any, Optional

import httpx
from mcp.server.fastmcp import FastMCP

mcp = FastMCP(
    "Google Ads (HTTP bridge)",
    instructions=(
        "Tools gọi Google Ads qua server deploy. Bắt buộc customer_id (CID 10 số). "
        "Nếu server có DATABASE_URL và đã lưu map CID→MCC, có thể bỏ qua mcc_id — dùng ads_resolve_mcc(customer_id) khi cần kiểm tra. "
        "Kỳ: date_range (TODAY, YESTERDAY, LAST_7_DAYS, LAST_14_DAYS, LAST_30_DAYS) "
        "hoặc start_date + end_date (YYYY-MM-DD, ví dụ từ 2026-05-05). "
        "Nhiều MCC: truyền mcc_id. CPA trong JSON metrics = cost/conversions. "
        "Target CPA đã set trên campaign: ads_campaign_bidding (không cần date_range). "
        "Auction Insights (Search): ads_get_auction_insights. "
        "Search terms Search: ads_search_term_performance; PMax: ads_pmax_search_term_insights. "
        "Tạo campaign mới (mutate): ads_create_campaign (SEARCH hoặc PERFORMANCE_MAX; mặc định PAUSED, tắt Search Partners & chọn PRESENCE). "
        "Thêm negative keywords: ads_add_negative_keywords. "
        "Thêm extensions (sitelink/callout/call/structured snippet) mọi cấp: ads_add_campaign_extensions (level=customer|campaign|ad_group). "
        "Xóa extensions mọi cấp: ads_remove_extensions (level=customer|campaign|ad_group, lọc theo asset_types hoặc resource_names_json). "
        "Đặt/thay thế lịch quảng cáo: ads_set_ad_schedule (hoặc truyền ad_schedules_json trong ads_create_campaign / ads_update_campaign). "
        "Thêm ad group Search vào campaign có sẵn: ads_add_ad_group. "
        "Cập nhật RSA: ads_update_responsive_search_ad. "
        "Cập nhật ad group: ads_update_ad_group. "
        "Cập nhật keyword bid/status: ads_update_keyword_bids. "
        "Thêm keyword vào ad group có sẵn: ads_add_keywords. "
        "Xóa keyword: ads_remove_keywords. "
        "Đọc copy RSA: ads_get_responsive_search_ads. "
        "Đọc & kiểm tra chính sách PMax Asset Group: ads_get_pmax_asset_groups. "
        "Sửa PMax Asset Group (URL, text assets, Search Themes, tắt Mở rộng URL): ads_update_pmax_asset_group. "
        "List ad groups: ads_list_ad_groups. "
        "Pause/đổi tên/xóa hoặc sửa Search Partners, Vị trí PRESENCE, Lịch chạy campaign: ads_update_campaign (status=REMOVED để xóa). "
        "Đổi ngân sách ngày: ads_update_campaign_budget. "
        "Đề xuất: ads_get_recommendations; bỏ qua: ads_dismiss_recommendations. "
        "Điểm tối ưu hóa (Optimization score %): ads_get_optimization_score. "
        "Quét hàng ngày dismiss đề xuất: ads_recommendation_auto_dismiss / ads_set_recommendation_auto_dismiss."
    ),
)

_HTTP_TIMEOUT = httpx.Timeout(180.0, connect=30.0)


def _base_url() -> str:
    return (os.environ.get("GOOGLE_ADS_MCP_BASE_URL") or "").strip().rstrip("/")


def _api_key() -> str:
    return (os.environ.get("MCP_API_KEY") or "").strip()


def _get(path: str, params: Optional[dict[str, Any]] = None) -> str:
    base = _base_url()
    key = _api_key()
    if not base or not key:
        return json.dumps(
            {
                "ok": False,
                "error": "Thiếu GOOGLE_ADS_MCP_BASE_URL hoặc MCP_API_KEY trong env của MCP server (máy local).",
            },
            ensure_ascii=False,
        )
    params = {k: v for k, v in (params or {}).items() if v is not None and str(v).strip() != ""}
    url = f"{base}{path}"
    try:
        r = httpx.get(
            url,
            params=params,
            headers={"X-MCP-API-Key": key},
            timeout=_HTTP_TIMEOUT,
        )
        return r.text
    except httpx.HTTPError as e:
        return json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False)


def _post(path: str, body: dict[str, Any]) -> str:
    base = _base_url()
    key = _api_key()
    if not base or not key:
        return json.dumps(
            {
                "ok": False,
                "error": "Thiếu GOOGLE_ADS_MCP_BASE_URL hoặc MCP_API_KEY trong env của MCP server (máy local).",
            },
            ensure_ascii=False,
        )
    payload = {k: v for k, v in body.items() if v is not None}
    url = f"{base}{path}"
    try:
        r = httpx.post(
            url,
            json=payload,
            headers={"X-MCP-API-Key": key, "Content-Type": "application/json"},
            timeout=_HTTP_TIMEOUT,
        )
        return r.text
    except httpx.HTTPError as e:
        return json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False)


def _delete(path: str, params: Optional[dict[str, Any]] = None) -> str:
    base = _base_url()
    key = _api_key()
    if not base or not key:
        return json.dumps(
            {
                "ok": False,
                "error": "Thiếu GOOGLE_ADS_MCP_BASE_URL hoặc MCP_API_KEY trong env của MCP server (máy local).",
            },
            ensure_ascii=False,
        )
    params = {k: v for k, v in (params or {}).items() if v is not None and str(v).strip() != ""}
    url = f"{base}{path}"
    try:
        r = httpx.delete(
            url,
            params=params,
            headers={"X-MCP-API-Key": key},
            timeout=_HTTP_TIMEOUT,
        )
        return r.text
    except httpx.HTTPError as e:
        return json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False)


def _period_params(
    date_range: str = "YESTERDAY",
    start_date: str = "",
    end_date: str = "",
) -> dict[str, str]:
    p: dict[str, str] = {}
    if start_date.strip() and end_date.strip():
        p["start_date"] = start_date.strip()
        p["end_date"] = end_date.strip()
    elif date_range.strip():
        p["date_range"] = date_range.strip()
    return p


def _customer_params(
    customer_id: str,
    mcc_id: str = "",
    *,
    date_range: str = "YESTERDAY",
    start_date: str = "",
    end_date: str = "",
) -> dict[str, Any]:
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    p.update(_period_params(date_range, start_date, end_date))
    return p


@mcp.tool()
def ads_mcp_health() -> str:
    """Kiểm tra server HTTP MCP; JSON gồm allowed_date_ranges và custom_date_range."""
    base = _base_url()
    if not base:
        return json.dumps({"ok": False, "error": "Chưa set GOOGLE_ADS_MCP_BASE_URL"}, ensure_ascii=False)
    try:
        r = httpx.get(f"{base}/mcp/v1/health", timeout=30.0)
        return r.text
    except httpx.HTTPError as e:
        return json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False)


@mcp.tool()
def ads_resolve_mcc(customer_id: str) -> str:
    """Tra MCC cho CID từ DB map (không dùng MCC mặc định). Gọi trước khi cần chắc chắn đúng MCC."""
    return _get("/mcp/v1/resolve_mcc", {"customer_id": customer_id})


@mcp.tool()
def ads_list_child_accounts(mcc_id: str = "") -> str:
    """Liệt kê tài khoản con dưới MCC."""
    return _get("/mcp/v1/child_accounts", {"mcc_id": mcc_id or None})


@mcp.tool()
def ads_list_campaigns(customer_id: str, mcc_id: str = "") -> str:
    """Danh sách chiến dịch (metadata: trạng thái, loại kênh), không theo kỳ ngày."""
    return _get("/mcp/v1/list_campaigns", {"customer_id": customer_id, "mcc_id": mcc_id or None})


@mcp.tool()
def ads_list_ad_groups(customer_id: str, mcc_id: str = "", campaign_id: str = "") -> str:
    """Danh sách ad group (id, tên, status). Lọc theo campaign_id nếu truyền."""
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    return _get("/mcp/v1/list_ad_groups", p)


@mcp.tool()
def ads_get_responsive_search_ads(
    customer_id: str,
    mcc_id: str = "",
    ad_id: str = "",
    ad_group_id: str = "",
    campaign_id: str = "",
) -> str:
    """
    Đọc copy RSA hiện tại: headlines, descriptions, final_urls, path1/path2.
    Lọc tùy chọn theo ad_id / ad_group_id / campaign_id.
    """
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    if ad_id.strip():
        p["ad_id"] = ad_id.strip()
    if ad_group_id.strip():
        p["ad_group_id"] = ad_group_id.strip()
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    return _get("/mcp/v1/responsive_search_ads", p)


@mcp.tool()
def ads_get_pmax_asset_groups(
    customer_id: str,
    mcc_id: str = "",
    campaign_id: str = "",
    asset_group_id: str = "",
    include_campaign_assets: bool = True,
) -> str:
    """
    Đọc chi tiết Nhóm thành phần PMax (Asset Group): final_urls, path1/path2, ad_strength,
    cài đặt tối ưu hóa URL/văn bản (asset_automation_settings), toàn bộ text/image/video assets
    kèm policy_summary (trạng thái duyệt & evidences từ chối), Search Themes và Campaign Assets.
    """
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    if asset_group_id.strip():
        p["asset_group_id"] = asset_group_id.strip()
    if not include_campaign_assets:
        p["include_campaign_assets"] = "false"
    return _get("/mcp/v1/pmax_asset_groups", p)


@mcp.tool()
def ads_update_pmax_asset_group(
    customer_id: str,
    asset_group_id: str,
    mcc_id: str = "",
    final_url: str = "",
    path1: str = "",
    path2: str = "",
    status: str = "",
    business_name: str = "",
    headlines_json: str = "",
    long_headlines_json: str = "",
    descriptions_json: str = "",
    remove_asset_group_asset_resource_names_json: str = "",
    search_themes_json: str = "",
    remove_signal_resource_names_json: str = "",
    final_url_expansion: str = "",
    text_asset_automation: str = "",
    payload_json: str = "",
) -> str:
    """
    Cập nhật PMax Asset Group (lấy asset_group_id từ ads_get_pmax_asset_groups):
    - final_url, path1, path2, status (ENABLED/PAUSED), business_name (<=25 ký tự)
    - headlines_json (3-15 Short Headlines <=30), long_headlines_json (1-5 <=90), descriptions_json (2-5 <=90)
      → thay thế nguyên tử toàn bộ nhóm text cùng loại để không lỗi thiếu số lượng tối thiểu PMax.
    - remove_asset_group_asset_resource_names_json: mảng resource_name cần gỡ lẻ (ảnh/video/text).
    - search_themes_json: mảng string thay thế Search Themes; remove_signal_resource_names_json: gỡ signal lẻ.
    - final_url_expansion / text_asset_automation: "true" | "false" | "" (giữ nguyên).
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body: dict[str, Any] = {"customer_id": customer_id, "asset_group_id": asset_group_id}
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if final_url.strip():
            body["final_url"] = final_url.strip()
        if path1.strip():
            body["path1"] = path1.strip()
        if path2.strip():
            body["path2"] = path2.strip()
        if status.strip():
            body["status"] = status.strip()
        if business_name.strip():
            body["business_name"] = business_name.strip()
        for param_name, json_str in (
            ("headlines", headlines_json),
            ("long_headlines", long_headlines_json),
            ("descriptions", descriptions_json),
            ("remove_asset_group_asset_resource_names", remove_asset_group_asset_resource_names_json),
            ("search_themes", search_themes_json),
            ("remove_signal_resource_names", remove_signal_resource_names_json),
        ):
            if json_str.strip():
                try:
                    parsed = json.loads(json_str)
                except json.JSONDecodeError as e:
                    return json.dumps(
                        {"ok": False, "error": f"{param_name}_json không hợp lệ: {e}"},
                        ensure_ascii=False,
                    )
                if not isinstance(parsed, list):
                    return json.dumps(
                        {"ok": False, "error": f"{param_name}_json phải là JSON array."},
                        ensure_ascii=False,
                    )
                body[param_name] = parsed
        if final_url_expansion.strip():
            body["final_url_expansion"] = final_url_expansion.strip()
        if text_asset_automation.strip():
            body["text_asset_automation"] = text_asset_automation.strip()

    body.setdefault("customer_id", customer_id)
    body.setdefault("asset_group_id", asset_group_id)
    if mcc_id.strip() and "mcc_id" not in body:
        body["mcc_id"] = mcc_id.strip()
    return _post("/mcp/v1/pmax_asset_group/update", body)


@mcp.tool()
def ads_campaign_bidding(customer_id: str, mcc_id: str = "") -> str:
    """Target CPA / target ROAS đang cấu hình trên từng chiến dịch (không phải CPA thực tế cost/conv)."""
    return _get("/mcp/v1/campaign_bidding", {"customer_id": customer_id, "mcc_id": mcc_id or None})


@mcp.tool()
def ads_customer_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "YESTERDAY",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Tổng metrics cấp tài khoản trong kỳ + CPA (cost/conversions). Dùng start_date+end_date (YYYY-MM-DD) cho khoảng tùy chỉnh."""
    return _get(
        "/mcp/v1/customer_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_campaign_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "YESTERDAY",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Metrics gộp theo từng chiến dịch (ENABLED+PAUSED) trong kỳ + CPA."""
    return _get(
        "/mcp/v1/campaign_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_keyword_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "YESTERDAY",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Keyword (keyword_view) trong kỳ, sắp xếp theo cost; Search-heavy."""
    return _get(
        "/mcp/v1/keyword_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_search_term_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Cụm từ tìm kiếm thực tế (search_term_view) trong kỳ — chỉ Search, không phải PMax."""
    return _get(
        "/mcp/v1/search_term_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_pmax_search_term_insights(
    customer_id: str,
    mcc_id: str = "",
    campaign_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Search term insights PMax (campaign_search_term_insight); truyền campaign_id PMax khi có thể."""
    params = _customer_params(
        customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date
    )
    if campaign_id.strip():
        params["campaign_id"] = campaign_id.strip()
    return _get("/mcp/v1/pmax_search_term_insights", params)


@mcp.tool()
def ads_campaign_budget_metrics(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_30_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Mỗi campaign: ngân sách ngày (xấp xỉ) + cost/clicks/impressions/conversions/CPA trong kỳ."""
    return _get(
        "/mcp/v1/campaign_budget_metrics",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_budget_alerts() -> str:
    """Danh sách CID tab Cảnh báo ngân sách: NS ngày, NS còn lại, số ngày còn (bản ghi check gần nhất trên Railway)."""
    return _get("/mcp/v1/budget_alerts")


@mcp.tool()
def ads_add_budget_alert(customer_id: str, mcc_id: str = "", label: str = "") -> str:
    """Thêm CID vào danh sách theo dõi cảnh báo ngân sách trên Railway."""
    return _post("/mcp/v1/budget_alerts", {"customer_id": customer_id, "mcc_id": mcc_id, "label": label})


@mcp.tool()
def ads_delete_budget_alert(customer_id: str) -> str:
    """Xóa CID khỏi danh sách theo dõi cảnh báo ngân sách trên Railway."""
    return _delete("/mcp/v1/budget_alerts", {"customer_id": customer_id})


@mcp.tool()
def ads_budget_runway(customer_id: str, mcc_id: str = "") -> str:
    """Live ngân sách tài khoản còn lại / NS ngày ENABLED / số ngày còn — cùng công thức tab cảnh báo."""
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    return _get("/mcp/v1/budget_runway", p)


@mcp.tool()
def ads_get_ad_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Theo từng quảng cáo (ad_group_ad): type, cost, clicks, conv, CPA trong kỳ."""
    return _get(
        "/mcp/v1/ad_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_get_negative_keywords(customer_id: str, mcc_id: str = "") -> str:
    """Từ khóa phủ định (campaign + ad group), cấu hình hiện tại; không phụ thuộc date_range."""
    return _get("/mcp/v1/negative_keywords", {"customer_id": customer_id, "mcc_id": mcc_id or None})


@mcp.tool()
def ads_get_keyword_status(
    customer_id: str,
    mcc_id: str = "",
    ad_group_id: str = "",
    campaign_id: str = "",
) -> str:
    """
    Snapshot trạng thái keyword + CPC tối đa + ước tính first-page / top-of-page.
    Tương đương cột Trạng thái (Đủ điều kiện / Có giới hạn / Dưới giá thầu trang đầu) và CPC tối đa trên UI.
    Không phụ thuộc date_range. Có thể lọc ad_group_id hoặc campaign_id.
    """
    p: dict[str, Any] = {"customer_id": customer_id, "mcc_id": mcc_id or None}
    if ad_group_id.strip():
        p["ad_group_id"] = ad_group_id.strip()
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    return _get("/mcp/v1/keyword_status", p)


@mcp.tool()
def ads_generate_keyword_ideas(
    customer_id: str,
    keywords: str,
    mcc_id: str = "",
    page_url: str = "",
    language_id: str = "1040",
    location_ids: str = "2704",
    keyword_plan_network: str = "GOOGLE_SEARCH_AND_PARTNERS",
    page_size: int = 0,
) -> str:
    """
    Keyword Planner — khám phá từ khóa mới (GenerateKeywordIdeas) từ seed.
    keywords: từ khóa gốc, cách nhau bởi dấu phẩy (vd: 'máy lạnh,điều hòa').
    page_url: tùy chọn URL seed. language_id mặc định 1040 (VI), location_ids mặc định 2704 (VN).
    page_size: giới hạn số ý tưởng (0 = lấy hết).
    """
    p: dict[str, Any] = {
        "customer_id": customer_id,
        "keywords": keywords,
        "language_id": language_id or "1040",
        "location_ids": location_ids or "2704",
        "keyword_plan_network": keyword_plan_network or "GOOGLE_SEARCH_AND_PARTNERS",
    }
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    if page_url.strip():
        p["page_url"] = page_url.strip()
    if page_size and int(page_size) > 0:
        p["page_size"] = int(page_size)
    return _get("/mcp/v1/generate_keyword_ideas", p)


@mcp.tool()
def ads_create_campaign(
    customer_id: str,
    campaign_type: str,
    campaign_name: str,
    daily_budget: float,
    mcc_id: str = "",
    final_url: str = "",
    ad_group_name: str = "",
    headlines: str = "",
    long_headlines: str = "",
    descriptions: str = "",
    keywords_json: str = "",
    default_cpc: float = 0,
    max_cpc_ceiling: float = 0,
    bidding_strategy: str = "",
    target_cpa: float = 0,
    geo_target_constant_ids: str = "2704",
    business_name: str = "",
    enable_campaign: bool = False,
    target_search_network: bool = False,
    target_content_network: bool = False,
    positive_geo_target_type: str = "PRESENCE",
    ad_schedules_json: str = "",
    pin_headline_count: int = 0,
    path1: str = "",
    path2: str = "",
    payload_json: str = "",
) -> str:
    """
    Tạo campaign mới qua Google Ads API (mutate). Mặc định PAUSED.

    campaign_type: SEARCH | PERFORMANCE_MAX
    daily_budget / default_cpc / max_cpc_ceiling / target_cpa: theo đơn vị tiền tệ tài khoản (vd VND).

    Cài đặt mạng / vị trí / lịch (hỗ trợ mặc định chuẩn):
    - target_search_network: false (mặc định tắt Đối tác tìm kiếm Google) | true
    - target_content_network: false (mặc định tắt Mạng Hiển thị)
    - positive_geo_target_type: PRESENCE (mặc định — Sự hiện diện) | PRESENCE_OR_INTEREST | SEARCH_INTEREST
    - ad_schedules_json: JSON array lịch chạy, vd:
      [{"days":["T2","T3","T4","T5","T6"],"start":"08:00","end":"12:00"},{"days":["T2","T3","T4","T5","T6"],"start":"13:00","end":"16:30"}]
      hoặc [{"day_of_week":"MONDAY","start_hour":8,"start_minute":0,"end_hour":12,"end_minute":0}]

    SEARCH bidding_strategy:
    - MAXIMIZE_CLICKS + max_cpc_ceiling (vd 25000) = Tối đa hóa lượt nhấp có trần CPC
    - MANUAL_CPC + default_cpc = CPC thủ công
    - TARGET_CPA + target_cpa; mặc định MAXIMIZE_CONVERSIONS nếu không chỉ định
    Chỉ truyền max_cpc_ceiling (không default_cpc) cũng được → tự chọn MAXIMIZE_CLICKS.

    SEARCH — bắt buộc: final_url, headlines (>=3, cách nhau dấu phẩy), descriptions (>=2),
    keywords_json: JSON array [{\"text\":\"từ khóa\",\"match_type\":\"PHRASE\"}] hoặc CSV text.

    PERFORMANCE_MAX — cần final_url; headlines (>=3, cách nhau dấu phẩy), descriptions (>=2);
    long_headlines tùy chọn (cách nhau dấu phẩy, tối đa 90 ký tự). business_name, geo mặc định VN.
    Vẫn cần upload ảnh/logo trên Google Ads UI trước khi chạy đầy đủ.

    Hoặc truyền payload_json (JSON đầy đủ) để ghi đè các field trên.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object JSON."}, ensure_ascii=False)
    else:
        body: dict[str, Any] = {
            "customer_id": customer_id,
            "campaign_type": campaign_type,
            "campaign_name": campaign_name,
            "daily_budget": daily_budget,
            "enable_campaign": enable_campaign,
            "target_search_network": target_search_network,
            "target_content_network": target_content_network,
            "positive_geo_target_type": (positive_geo_target_type or "PRESENCE").strip() or "PRESENCE",
            "pin_headline_count": max(0, int(pin_headline_count or 0)),
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if final_url.strip():
            body["final_url"] = final_url.strip()
        if ad_group_name.strip():
            body["ad_group_name"] = ad_group_name.strip()
        if headlines.strip():
            body["headlines"] = [p.strip() for p in headlines.split(",") if p.strip()]
        if long_headlines.strip():
            body["long_headlines"] = [p.strip() for p in long_headlines.split(",") if p.strip()]
        if descriptions.strip():
            body["descriptions"] = [p.strip() for p in descriptions.split(",") if p.strip()]
        if keywords_json.strip():
            try:
                kw = json.loads(keywords_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
            body["keywords"] = kw
        if ad_schedules_json.strip():
            try:
                body["ad_schedules"] = json.loads(ad_schedules_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"ad_schedules_json không hợp lệ: {e}"}, ensure_ascii=False)
        if default_cpc and float(default_cpc) > 0:
            body["default_cpc"] = float(default_cpc)
        if max_cpc_ceiling and float(max_cpc_ceiling) > 0:
            body["max_cpc_ceiling"] = float(max_cpc_ceiling)
        if bidding_strategy.strip():
            body["bidding_strategy"] = bidding_strategy.strip()
        if target_cpa and float(target_cpa) > 0:
            body["target_cpa"] = float(target_cpa)
        if geo_target_constant_ids.strip():
            body["geo_target_constant_ids"] = [
                p.strip() for p in geo_target_constant_ids.split(",") if p.strip()
            ]
        if business_name.strip():
            body["business_name"] = business_name.strip()
        if path1.strip():
            body["path1"] = path1.strip()[:15]
        if path2.strip():
            body["path2"] = path2.strip()[:15]

    if "customer_id" not in body:
        body["customer_id"] = customer_id

    if not body.get("keywords") and body.get("keywords_json"):
        raw_kw_json = body.get("keywords_json")
        if isinstance(raw_kw_json, str) and raw_kw_json.strip():
            try:
                body["keywords"] = json.loads(raw_kw_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        elif isinstance(raw_kw_json, list):
            body["keywords"] = raw_kw_json
    body.pop("keywords_json", None)

    return _post("/mcp/v1/create_campaign", body)


@mcp.tool()
def ads_add_negative_keywords(
    customer_id: str,
    campaign_id: str,
    keywords_json: str,
    level: str = "campaign",
    ad_group_id: str = "",
    mcc_id: str = "",
) -> str:
    """
    Thêm từ khóa phủ định lên campaign hoặc ad group có sẵn.
    level: campaign | ad_group. keywords_json: [{\"text\":\"...\",\"match_type\":\"PHRASE\"}, ...]
    """
    try:
        keywords = json.loads(keywords_json)
    except json.JSONDecodeError as e:
        return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
    body: dict[str, Any] = {
        "customer_id": customer_id,
        "campaign_id": campaign_id,
        "level": level,
        "keywords": keywords,
    }
    if mcc_id.strip():
        body["mcc_id"] = mcc_id.strip()
    if ad_group_id.strip():
        body["ad_group_id"] = ad_group_id.strip()
    return _post("/mcp/v1/add_negative_keywords", body)


@mcp.tool()
def ads_add_campaign_extensions(
    customer_id: str,
    campaign_id: str = "",
    mcc_id: str = "",
    level: str = "campaign",
    ad_group_id: str = "",
    sitelinks_json: str = "",
    callouts: str = "",
    callouts_json: str = "",
    structured_snippets_json: str = "",
    snippet_locale: str = "vi",
    phone_number: str = "",
    phone_country_code: str = "VN",
    payload_json: str = "",
) -> str:
    """
    Gắn extension Sitelink / Callout / Call / Structured Snippet ở mọi cấp:
    - level=customer (account): toàn tài khoản — không cần campaign_id
    - level=campaign: cần campaign_id
    - level=ad_group: cần ad_group_id (gắn đúng 1 nhóm quảng cáo)

    sitelinks_json: [{\"link_text\":\"...\",\"final_url\":\"https://...\",\"description1\":\"?\",\"description2\":\"?\"}]
    callouts_json: [\"Chú thích 1\",\"Chú thích 2\"] (ưu tiên hơn callouts CSV).
    callouts: CSV cách nhau dấu phẩy (dễ cắt nhầm nếu text có dấu phẩy — nên dùng callouts_json).
    structured_snippets_json: [{\"header\":\"Dịch vụ\",\"values\":[\"Mục 1\",\"Mục 2\",\"Mục 3\"]}]
      — header EN/VI (vd Service catalog / Dịch vụ); values 3–10 mục, mỗi mục ≤ 25 ký tự.
      snippet_locale=vi (mặc định) map alias → header tiếng Việt; =en → tiếng Anh.
    Hoặc payload_json (JSON đầy đủ).
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body = {
            "customer_id": customer_id,
            "level": (level or "campaign").strip().lower() or "campaign",
            "phone_country_code": phone_country_code or "VN",
            "snippet_locale": (snippet_locale or "vi").strip() or "vi",
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if campaign_id.strip():
            body["campaign_id"] = campaign_id.strip()
        if ad_group_id.strip():
            body["ad_group_id"] = ad_group_id.strip()
        if sitelinks_json.strip():
            try:
                body["sitelinks"] = json.loads(sitelinks_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"sitelinks_json không hợp lệ: {e}"}, ensure_ascii=False)
        if callouts_json.strip():
            try:
                body["callouts"] = json.loads(callouts_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"callouts_json không hợp lệ: {e}"}, ensure_ascii=False)
        elif callouts.strip():
            body["callouts"] = [p.strip() for p in callouts.split(",") if p.strip()]
        if structured_snippets_json.strip():
            try:
                body["structured_snippets"] = json.loads(structured_snippets_json)
            except json.JSONDecodeError as e:
                return json.dumps(
                    {"ok": False, "error": f"structured_snippets_json không hợp lệ: {e}"},
                    ensure_ascii=False,
                )
        if phone_number.strip():
            body["phone_number"] = phone_number.strip()
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    if not body.get("level"):
        body["level"] = (level or "campaign").strip().lower() or "campaign"
    if not body.get("snippet_locale") and snippet_locale.strip():
        body["snippet_locale"] = snippet_locale.strip()
    return _post("/mcp/v1/add_campaign_extensions", body)


@mcp.tool()
def ads_remove_extensions(
    customer_id: str,
    level: str = "campaign",
    campaign_id: str = "",
    ad_group_id: str = "",
    asset_types: str = "",
    resource_names_json: str = "",
    mcc_id: str = "",
) -> str:
    """
    Xóa asset extension links (Sitelink / Callout / Structured Snippet / Call) ở cấp:
    - level=customer (tài khoản) | campaign (cần campaign_id) | ad_group (cần ad_group_id)
    Bắt buộc truyền ít nhất một trong hai để bảo vệ Call Asset:
    - asset_types: CSV, vd "SITELINK,CALLOUT,STRUCTURED_SNIPPET" (hoặc "CALL")
    - resource_names_json: JSON array resource_name cụ thể cần gỡ.
    """
    body: dict[str, Any] = {
        "customer_id": customer_id,
        "level": (level or "campaign").strip().lower() or "campaign",
    }
    if mcc_id.strip():
        body["mcc_id"] = mcc_id.strip()
    if campaign_id.strip():
        body["campaign_id"] = campaign_id.strip()
    if ad_group_id.strip():
        body["ad_group_id"] = ad_group_id.strip()
    if asset_types.strip():
        body["asset_types"] = [p.strip() for p in asset_types.split(",") if p.strip()]
    if resource_names_json.strip():
        try:
            body["resource_names"] = json.loads(resource_names_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"resource_names_json không hợp lệ: {e}"}, ensure_ascii=False)
    return _post("/mcp/v1/remove_extensions", body)


@mcp.tool()
def ads_add_ad_group(
    customer_id: str,
    campaign_id: str,
    ad_group_name: str,
    final_url: str,
    headlines: str,
    descriptions: str,
    keywords_json: str,
    mcc_id: str = "",
    default_cpc: float = 0,
    enable_ad_group: bool = True,
    pin_headline_count: int = 0,
    path1: str = "",
    path2: str = "",
    payload_json: str = "",
) -> str:
    """
    Thêm ad group Search (+ keywords + RSA) vào campaign Search đã có.

    headlines / descriptions: cách nhau dấu phẩy (>=3 / >=2).
    keywords_json: [{\"text\":\"...\",\"match_type\":\"PHRASE\"}, ...]
    default_cpc: chỉ khi campaign MANUAL_CPC; campaign MAXIMIZE_CLICKS thì bỏ qua.
    enable_ad_group: true = ENABLED, false = PAUSED.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        try:
            keywords = json.loads(keywords_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        body = {
            "customer_id": customer_id,
            "campaign_id": campaign_id,
            "ad_group_name": ad_group_name,
            "final_url": final_url,
            "headlines": [p.strip() for p in headlines.split(",") if p.strip()],
            "descriptions": [p.strip() for p in descriptions.split(",") if p.strip()],
            "keywords": keywords,
            "enable_ad_group": enable_ad_group,
            "pin_headline_count": max(0, int(pin_headline_count or 0)),
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if default_cpc and float(default_cpc) > 0:
            body["default_cpc"] = float(default_cpc)
        if path1.strip():
            body["path1"] = path1.strip()[:15]
        if path2.strip():
            body["path2"] = path2.strip()[:15]
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    return _post("/mcp/v1/add_ad_group", body)


@mcp.tool()
def ads_update_responsive_search_ad(
    customer_id: str,
    ad_group_id: str,
    ad_id: str,
    mcc_id: str = "",
    final_url: str = "",
    headlines: str = "",
    descriptions: str = "",
    status: str = "",
    pin_headline_count: int = 0,
    path1: str = "",
    path2: str = "",
    payload_json: str = "",
) -> str:
    """
    Cập nhật Responsive Search Ad có sẵn (headlines, descriptions, path1, path2, final_url, status, pin_headline_count).
    ad_id lấy từ ads_get_ad_performance. headlines/descriptions: cách nhau dấu phẩy (>=3 / >=2).
    path1 / path2: đường dẫn hiển thị (<= 15 ký tự mỗi phần).
    pin_headline_count > 0 sẽ ghim N tiêu đề đầu tiên vào Vị trí 1 (HEADLINE_1);
    hoặc truyền payload_json với object {"text":"...","pin":1|2|3}.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body: dict[str, Any] = {
            "customer_id": customer_id,
            "ad_group_id": ad_group_id,
            "ad_id": ad_id,
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if final_url.strip():
            body["final_url"] = final_url.strip()
        if headlines.strip():
            body["headlines"] = [p.strip() for p in headlines.split(",") if p.strip()]
        if descriptions.strip():
            body["descriptions"] = [p.strip() for p in descriptions.split(",") if p.strip()]
        if status.strip():
            body["status"] = status.strip().upper()
        if pin_headline_count and int(pin_headline_count) > 0:
            body["pin_headline_count"] = int(pin_headline_count)
        if path1.strip():
            body["path1"] = path1.strip()[:15]
        if path2.strip():
            body["path2"] = path2.strip()[:15]
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    return _post("/mcp/v1/update_responsive_search_ad", body)


@mcp.tool()
def ads_update_ad_group(
    customer_id: str,
    ad_group_id: str,
    mcc_id: str = "",
    ad_group_name: str = "",
    status: str = "",
    default_cpc: float = 0,
    payload_json: str = "",
) -> str:
    """
    Cập nhật ad group Search: tên, status (ENABLED/PAUSED), default_cpc (chỉ MANUAL_CPC).
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body = {
            "customer_id": customer_id,
            "ad_group_id": ad_group_id,
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if ad_group_name.strip():
            body["ad_group_name"] = ad_group_name.strip()
        if status.strip():
            body["status"] = status.strip().upper()
        if default_cpc and float(default_cpc) > 0:
            body["default_cpc"] = float(default_cpc)
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    return _post("/mcp/v1/update_ad_group", body)


@mcp.tool()
def ads_add_keywords(
    customer_id: str,
    ad_group_id: str,
    keywords_json: str,
    mcc_id: str = "",
    default_cpc: float = 0,
    payload_json: str = "",
) -> str:
    """
    Thêm keyword mới vào ad group Search đã có (không tạo ad group mới).
    keywords_json: [{\"text\":\"...\",\"match_type\":\"PHRASE\"}, ...]
    default_cpc / cpc_bid trong từng keyword chỉ khi campaign MANUAL_CPC.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        try:
            keywords = json.loads(keywords_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        body = {
            "customer_id": customer_id,
            "ad_group_id": ad_group_id,
            "keywords": keywords,
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if default_cpc and float(default_cpc) > 0:
            body["default_cpc"] = float(default_cpc)
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    if not body.get("keywords") and body.get("keywords_json"):
        raw_kw_json = body.get("keywords_json")
        if isinstance(raw_kw_json, str) and raw_kw_json.strip():
            try:
                body["keywords"] = json.loads(raw_kw_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        elif isinstance(raw_kw_json, list):
            body["keywords"] = raw_kw_json
    body.pop("keywords_json", None)
    return _post("/mcp/v1/add_keywords", body)


@mcp.tool()
def ads_remove_keywords(
    customer_id: str,
    ad_group_id: str,
    keywords_json: str,
    mcc_id: str = "",
    payload_json: str = "",
) -> str:
    """
    Xóa hẳn keyword khỏi ad group (REMOVE). Muốn tạm tắt dùng ads_update_keyword_bids status=PAUSED.
    keywords_json: [{\"criterion_id\":\"...\"}, ...] hoặc [{\"text\":\"...\",\"match_type\":\"PHRASE\"}, ...]
    criterion_id lấy từ ads_get_keyword_status.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        try:
            keywords = json.loads(keywords_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        body = {
            "customer_id": customer_id,
            "ad_group_id": ad_group_id,
            "keywords": keywords,
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    if not body.get("keywords") and body.get("keywords_json"):
        raw_kw_json = body.get("keywords_json")
        if isinstance(raw_kw_json, str) and raw_kw_json.strip():
            try:
                body["keywords"] = json.loads(raw_kw_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        elif isinstance(raw_kw_json, list):
            body["keywords"] = raw_kw_json
    body.pop("keywords_json", None)
    return _post("/mcp/v1/remove_keywords", body)


@mcp.tool()
def ads_update_campaign(
    customer_id: str,
    campaign_id: str,
    mcc_id: str = "",
    campaign_name: str = "",
    status: str = "",
    target_search_network: str = "",
    target_content_network: str = "",
    positive_geo_target_type: str = "",
    ad_schedules_json: str = "",
    payload_json: str = "",
) -> str:
    """
    Cập nhật campaign: đổi tên, status (ENABLED / PAUSED / REMOVED),
    target_search_network ("false" để tắt Đối tác tìm kiếm, "true" để bật),
    target_content_network ("false" / "true"),
    positive_geo_target_type ("PRESENCE" = Sự hiện diện | "PRESENCE_OR_INTEREST"),
    và/hoặc ad_schedules_json (thay thế lịch chạy quảng cáo).
    REMOVED = xóa vĩnh viễn trên Google Ads (không hoàn tác qua API).
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body = {
            "customer_id": customer_id,
            "campaign_id": campaign_id,
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if campaign_name.strip():
            body["campaign_name"] = campaign_name.strip()
        if status.strip():
            body["status"] = status.strip().upper()
        if target_search_network.strip():
            body["target_search_network"] = target_search_network.strip()
        if target_content_network.strip():
            body["target_content_network"] = target_content_network.strip()
        if positive_geo_target_type.strip():
            body["positive_geo_target_type"] = positive_geo_target_type.strip()
        if ad_schedules_json.strip():
            try:
                body["ad_schedules"] = json.loads(ad_schedules_json)
            except json.JSONDecodeError as e:
                return json.dumps({"ok": False, "error": f"ad_schedules_json không hợp lệ: {e}"}, ensure_ascii=False)
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    return _post("/mcp/v1/update_campaign", body)


@mcp.tool()
def ads_set_ad_schedule(
    customer_id: str,
    campaign_id: str,
    ad_schedules_json: str,
    replace_existing: bool = True,
    mcc_id: str = "",
) -> str:
    """
    Cài đặt hoặc thay thế lịch chạy quảng cáo (Ad Schedule) cho campaign có sẵn (Search hoặc PMax).
    ad_schedules_json hỗ trợ:
    - Rút gọn: [{"days":["T2","T3","T4","T5","T6"],"start":"08:00","end":"12:00"},{"days":["T2","T3","T4","T5","T6"],"start":"13:00","end":"16:30"}]
    - Chi tiết: [{"day_of_week":"MONDAY","start_hour":8,"start_minute":0,"end_hour":12,"end_minute":0}]
    """
    try:
        schedules = json.loads(ad_schedules_json)
    except json.JSONDecodeError as e:
        return json.dumps({"ok": False, "error": f"ad_schedules_json không hợp lệ: {e}"}, ensure_ascii=False)
    body: dict[str, Any] = {
        "customer_id": customer_id,
        "campaign_id": campaign_id,
        "ad_schedules": schedules,
        "replace_existing": replace_existing,
    }
    if mcc_id.strip():
        body["mcc_id"] = mcc_id.strip()
    return _post("/mcp/v1/set_ad_schedule", body)


@mcp.tool()
def ads_update_campaign_budget(
    customer_id: str,
    campaign_id: str,
    daily_budget: float,
    mcc_id: str = "",
    payload_json: str = "",
) -> str:
    """
    Đổi ngân sách ngày (daily_budget) của campaign. Số tiền theo đơn vị tiền tệ tài khoản (vd VND).
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body = {
            "customer_id": customer_id,
            "campaign_id": campaign_id,
            "daily_budget": float(daily_budget),
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    return _post("/mcp/v1/update_campaign_budget", body)


@mcp.tool()
def ads_update_keyword_bids(
    customer_id: str,
    ad_group_id: str,
    keywords_json: str,
    mcc_id: str = "",
    payload_json: str = "",
) -> str:
    """
    Cập nhật bid/status keyword trong ad group.
    keywords_json: [{\"criterion_id\":\"...\",\"cpc_bid\":15000,\"status\":\"ENABLED\"}, ...]
    Hoặc {\"text\":\"...\",\"match_type\":\"PHRASE\", ...}. criterion_id từ ads_get_keyword_status.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        try:
            keywords = json.loads(keywords_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}, ensure_ascii=False)
        body = {
            "customer_id": customer_id,
            "ad_group_id": ad_group_id,
            "keywords": keywords,
        }
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    return _post("/mcp/v1/update_keyword_bids", body)


@mcp.tool()
def ads_get_ad_group_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Metrics gộp theo nhóm quảng cáo trong kỳ + CPA."""
    return _get(
        "/mcp/v1/ad_group_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_get_keyword_quality_score(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_30_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Quality score lịch sử (bucket) theo keyword; bản ghi segments.date mới nhất trong kỳ."""
    return _get(
        "/mcp/v1/keyword_quality_score",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_get_audience_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Đối tượng (ad_group_audience_view): display_name, type, metrics, CPA trong kỳ."""
    return _get(
        "/mcp/v1/audience_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_get_asset_performance(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_30_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Asset trong asset group (PMax…): type, metrics, CPA trong kỳ."""
    return _get(
        "/mcp/v1/asset_performance",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_get_auction_insights(
    customer_id: str,
    mcc_id: str = "",
    campaign_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Search Auction Insights (đối thủ): domain, impression share, overlap, outranking, top/abs top, position above. Chỉ Search."""
    p = _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date)
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    return _get("/mcp/v1/auction_insights", p)


@mcp.tool()
def ads_get_change_history(
    customer_id: str,
    mcc_id: str = "",
    date_range: str = "LAST_7_DAYS",
    start_date: str = "",
    end_date: str = "",
) -> str:
    """Lịch sử thay đổi (change_event): thời điểm, loại resource, user, field đổi."""
    return _get(
        "/mcp/v1/change_history",
        _customer_params(customer_id, mcc_id, date_range=date_range, start_date=start_date, end_date=end_date),
    )


@mcp.tool()
def ads_get_recommendations(
    customer_id: str,
    mcc_id: str = "",
    campaign_id: str = "",
    recommendation_type: str = "",
    include_dismissed: bool = False,
) -> str:
    """
    Liệt kê đề xuất (tab Đề xuất). Trả resource_name / recommendation_id để dismiss.
    recommendation_type: tùy chọn, vd KEYWORD, CAMPAIGN_BUDGET (CSV nhiều type được).
    """
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    if recommendation_type.strip():
        p["recommendation_type"] = recommendation_type.strip()
    if include_dismissed:
        p["include_dismissed"] = "true"
    return _get("/mcp/v1/recommendations", p)


@mcp.tool()
def ads_get_optimization_score(
    customer_id: str,
    mcc_id: str = "",
    campaign_id: str = "",
    include_paused: bool = True,
) -> str:
    """
    Điểm tối ưu hóa (Optimization score, tab Đề xuất) của tài khoản và từng campaign chưa xóa.
    Trả optimization_score (0–1) và optimization_score_percent (%); null = Google không tính điểm.
    include_paused=false: chỉ campaign ENABLED.
    """
    p: dict[str, Any] = {"customer_id": customer_id}
    if mcc_id.strip():
        p["mcc_id"] = mcc_id.strip()
    if campaign_id.strip():
        p["campaign_id"] = campaign_id.strip()
    if not include_paused:
        p["include_paused"] = "false"
    return _get("/mcp/v1/optimization_score", p)


@mcp.tool()
def ads_recommendation_auto_dismiss(customer_id: str = "") -> str:
    """Danh sách CID bật quét hàng ngày dismiss đề xuất trên Railway. Truyền customer_id để lọc 1 CID."""
    p: dict[str, Any] = {}
    if customer_id.strip():
        p["customer_id"] = customer_id.strip()
    return _get("/mcp/v1/recommendation_auto_dismiss", p)


@mcp.tool()
def ads_set_recommendation_auto_dismiss(
    customer_id: str,
    mcc_id: str = "",
    label: str = "",
    active: bool = True,
) -> str:
    """Bật/tắt quét hàng ngày: nếu tài khoản có đề xuất thì Railway tự dismiss (không cần mở app)."""
    return _post(
        "/mcp/v1/recommendation_auto_dismiss",
        {"customer_id": customer_id, "mcc_id": mcc_id, "label": label, "active": active},
    )


@mcp.tool()
def ads_delete_recommendation_auto_dismiss(customer_id: str) -> str:
    """Xóa CID khỏi danh sách quét dismiss đề xuất hàng ngày."""
    return _delete("/mcp/v1/recommendation_auto_dismiss", {"customer_id": customer_id})


@mcp.tool()
def ads_dismiss_recommendations(
    customer_id: str,
    resource_names_json: str = "",
    mcc_id: str = "",
    resource_name: str = "",
    payload_json: str = "",
    dismiss_all: bool = False,
) -> str:
    """
    Bỏ qua (dismiss) đề xuất — không áp dụng thay đổi.
    resource_names_json: [\"customers/.../recommendations/123\", ...] hoặc [\"123\", ...]
    Hoặc một resource_name / recommendation_id. Lấy id từ ads_get_recommendations.
    dismiss_all=true: bỏ qua tất cả đề xuất đang mở trên tài khoản.
    """
    if payload_json.strip():
        try:
            body = json.loads(payload_json)
        except json.JSONDecodeError as e:
            return json.dumps({"ok": False, "error": f"payload_json không hợp lệ: {e}"}, ensure_ascii=False)
        if not isinstance(body, dict):
            return json.dumps({"ok": False, "error": "payload_json phải là object."}, ensure_ascii=False)
    else:
        body = {"customer_id": customer_id}
        if mcc_id.strip():
            body["mcc_id"] = mcc_id.strip()
        if resource_names_json.strip():
            try:
                body["resource_names"] = json.loads(resource_names_json)
            except json.JSONDecodeError as e:
                return json.dumps(
                    {"ok": False, "error": f"resource_names_json không hợp lệ: {e}"},
                    ensure_ascii=False,
                )
        if resource_name.strip():
            body["resource_name"] = resource_name.strip()
        if dismiss_all:
            body["dismiss_all"] = True
    if "customer_id" not in body:
        body["customer_id"] = customer_id
    if dismiss_all:
        body["dismiss_all"] = True
    return _post("/mcp/v1/dismiss_recommendations", body)


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
