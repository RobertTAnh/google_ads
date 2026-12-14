"""
HTTP API cho MCP / agent: JSON read-only, bảo vệ bằng MCP_API_KEY.
Prefix URL: /mcp/v1/...

Query kỳ: `date_range` (GAQL DURING) hoặc `start_date` + `end_date` (YYYY-MM-DD, GAQL BETWEEN).
"""

from __future__ import annotations

import os
import json
from dataclasses import asdict
from typing import Any, Callable, Optional

from flask import Blueprint, jsonify, request

from cid_mcc_store import lookup_mcc_for_customer
from budget_alert_store import delete_watch, list_watch, upsert_watch
from rec_dismiss_store import (
    delete_auto_dismiss,
    get_auto_dismiss,
    list_auto_dismiss,
    upsert_auto_dismiss,
)

from google_ads_helper import (
    ALLOWED_MCP_DATE_RANGES,
    DEFAULT_KEYWORD_PLAN_LANGUAGE_ID,
    DEFAULT_KEYWORD_PLAN_LOCATION_IDS,
    GoogleAdsHelperError,
    McpDateFilter,
    CHANGE_EVENT_GAQL_LIMIT,
    resolve_mcp_auction_insight_date_filter,
    resolve_mcp_date_filter,
    create_campaign_for_customer,
    generate_keyword_ideas,
    add_campaign_extensions,
    remove_extensions,
    parse_structured_snippet_specs,
    parse_ad_schedule_specs,
    add_negative_keywords,
    add_search_ad_group_to_campaign,
    add_keywords_to_ad_group,
    remove_keywords_from_ad_group,
    update_responsive_search_ad,
    update_ad_group,
    update_keyword_bids,
    update_campaign,
    set_campaign_ad_schedule,
    update_campaign_budget,
    list_responsive_search_ads,
    get_pmax_asset_groups_for_customer,
    update_pmax_asset_group,
    list_ad_groups_for_customer,
    list_recommendations_for_customer,
    get_optimization_score,
    dismiss_recommendations,
    dismiss_all_recommendations,
    get_ad_group_metrics_for_date_range,
    get_auction_insights_for_campaigns,
    get_ad_performance_for_date_range,
    get_asset_performance_for_date_range,
    get_audience_performance_for_date_range,
    get_campaign_budget_metrics_for_date_range,
    get_campaign_metrics_for_date_range,
    get_change_events_for_date_range,
    get_customer_metrics_for_date_range,
    evaluate_budget_runway,
    get_keyword_metrics_for_date_range,
    get_keyword_quality_scores_for_date_range,
    get_pmax_search_term_insights_for_date_range,
    get_search_term_metrics_for_date_range,
    list_campaign_bidding_for_customers,
    list_campaigns_for_customers,
    list_child_accounts_under_mcc,
    list_keyword_status_for_customer,
    list_negative_keywords_for_customer,
)


def _mcp_api_key_expected() -> str:
    return (os.getenv("MCP_API_KEY") or "").strip()


def _mcp_extract_key() -> str:
    key = (request.headers.get("X-MCP-API-Key") or "").strip()
    auth = (request.headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        key = auth[7:].strip()
    return key


def _mcp_auth_error_response():
    expected = _mcp_api_key_expected()
    if not expected:
        return (
            jsonify(
                {
                    "ok": False,
                    "error": "Server chưa cấu hình MCP_API_KEY. Thêm biến này trên Railway / .env rồi deploy lại.",
                }
            ),
            503,
        )
    if _mcp_extract_key() != expected:
        return jsonify({"ok": False, "error": "Unauthorized. Gửi header X-MCP-API-Key hoặc Authorization: Bearer."}), 401
    return None


def _parse_date_filter_arg() -> McpDateFilter:
    try:
        return resolve_mcp_date_filter(
            date_range=request.args.get("date_range"),
            start_date=request.args.get("start_date"),
            end_date=request.args.get("end_date"),
        )
    except GoogleAdsHelperError as e:
        raise ValueError(str(e)) from e


def _parse_auction_insight_date_filter_arg() -> McpDateFilter:
    try:
        return resolve_mcp_auction_insight_date_filter(
            date_range=request.args.get("date_range"),
            start_date=request.args.get("start_date"),
            end_date=request.args.get("end_date"),
        )
    except GoogleAdsHelperError as e:
        raise ValueError(str(e)) from e


def _date_filter_call_kwargs(df: McpDateFilter) -> dict[str, str]:
    if df.is_custom:
        return {"start_date": df.start_date or "", "end_date": df.end_date or ""}
    return {"date_range": df.label}


def _date_filter_json(df: McpDateFilter) -> dict[str, Any]:
    out: dict[str, Any] = {"date_range": df.label}
    if df.is_custom:
        out["start_date"] = df.start_date
        out["end_date"] = df.end_date
    return out


def register_mcp_routes(
    app: Any,
    *,
    build_google_ads_client_for_mcc: Callable[[str], Any],
    normalize_customer_id: Callable[[str], str],
    default_mcc_id: str,
    database_url: Optional[str] = None,
    run_cid_sync: Optional[Callable[[], dict]] = None,
) -> None:
    bp = Blueprint("mcp", __name__, url_prefix="/mcp/v1")

    _MCC_ERR = (
        "Thiếu MCC: truyền ?mcc_id= hoặc lưu CID→MCC trong DB (bảng customer_mcc_map; "
        "trang web /cid-mcc-map khi đã cấu hình DATABASE_URL)."
    )

    def _resolve_mcc_pair(*, use_db_lookup: bool) -> tuple[str, str]:
        raw = (request.args.get("mcc_id") or "").strip()
        if raw:
            return normalize_customer_id(raw), "query_param"
        cid = normalize_customer_id(request.args.get("customer_id", "") or "")
        if use_db_lookup and database_url and cid:
            mcc = lookup_mcc_for_customer(database_url, cid)
            if mcc:
                return normalize_customer_id(mcc), "db_map"
        fb = normalize_customer_id(default_mcc_id or "")
        if fb:
            return fb, "default"
        return "", "missing"

    @bp.get("/health")
    def health():
        configured = bool(_mcp_api_key_expected())
        return jsonify(
            {
                "ok": True,
                "service": "google-ads-mcp-http",
                "mcp_data_routes_enabled": configured,
                "allowed_date_ranges": list(ALLOWED_MCP_DATE_RANGES),
                "custom_date_range": {
                    "start_date": "YYYY-MM-DD",
                    "end_date": "YYYY-MM-DD",
                    "note": "Truyền cả start_date và end_date; ưu tiên hơn date_range. Không giới hạn độ dài khoảng ngày phía app.",
                },
                "customer_mcc_map_enabled": bool(database_url),
                "hint": "Nếu có DATABASE_URL và đã lưu map CID→MCC, có thể bỏ qua mcc_id khi gọi các route có customer_id.",
            }
        )

    @bp.get("/resolve_mcc")
    def resolve_mcc():
        """Tra cứu MCC cho CID: ưu tiên ?mcc_id=, sau đó bảng map; không dùng MCC mặc định env (tránh nhầm)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        raw = (request.args.get("mcc_id") or "").strip()
        if raw:
            return jsonify(
                {
                    "ok": True,
                    "customer_id": cid,
                    "mcc_customer_id": normalize_customer_id(raw),
                    "mcc_resolved_via": "query_param",
                }
            )
        if database_url:
            mcc = lookup_mcc_for_customer(database_url, cid)
            if mcc:
                return jsonify(
                    {
                        "ok": True,
                        "customer_id": cid,
                        "mcc_customer_id": normalize_customer_id(mcc),
                        "mcc_resolved_via": "db_map",
                    }
                )
        return (
            jsonify(
                {
                    "ok": False,
                    "customer_id": cid,
                    "error": "Chưa có map CID→MCC trong DB. Thêm tại /cid-mcc-map (web) hoặc truyền ?mcc_id=.",
                }
            ),
            404,
        )

    @bp.get("/child_accounts")
    def child_accounts():
        err = _mcp_auth_error_response()
        if err:
            return err
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=False)
        if not mcc_id:
            return jsonify({"ok": False, "error": "Thiếu mcc_id (query) và không có MCC mặc định trong cấu hình."}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            children = list_child_accounts_under_mcc(client, mcc_id)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "count": len(children),
                    "accounts": [asdict(a) for a in children],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/list_campaigns")
    def list_campaigns():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id (tài khoản con, 10 chữ số)."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_campaigns_for_customers(client, [cid])
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "campaigns": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/list_ad_groups")
    def list_ad_groups():
        """Danh sách ad group (metadata), không theo kỳ ngày."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400

        raw_cap = (request.args.get("campaign_id") or "").strip()
        campaign_id = None
        if raw_cap:
            digits = "".join(ch for ch in raw_cap if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "campaign_id không hợp lệ."}), 400
            campaign_id = digits

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_ad_groups_for_customer(client, cid, campaign_id=campaign_id)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "campaign_id": campaign_id,
                    "ad_groups": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/responsive_search_ads")
    def responsive_search_ads():
        """Đọc copy RSA hiện tại (headlines, descriptions, final_urls)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400

        def _digits(name: str) -> str | None:
            raw = (request.args.get(name) or "").strip()
            if not raw:
                return None
            digits = "".join(ch for ch in raw if ch.isdigit())
            if not digits:
                raise ValueError(f"{name} không hợp lệ.")
            return digits

        try:
            ad_id = _digits("ad_id")
            ad_group_id = _digits("ad_group_id")
            campaign_id = _digits("campaign_id")
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_responsive_search_ads(
                client,
                cid,
                ad_id=ad_id,
                ad_group_id=ad_group_id,
                campaign_id=campaign_id,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "Snapshot copy RSA hiện tại; không gắn metrics kỳ.",
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/pmax_asset_groups")
    def pmax_asset_groups():
        """Đọc chi tiết PMax Asset Group, assets + policy_summary, Search Themes và Campaign Assets."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400

        def _digits(name: str) -> str | None:
            raw = (request.args.get(name) or "").strip()
            if not raw:
                return None
            digits = "".join(ch for ch in raw if ch.isdigit())
            if not digits:
                raise ValueError(f"{name} không hợp lệ.")
            return digits

        try:
            campaign_id = _digits("campaign_id")
            asset_group_id = _digits("asset_group_id")
            include_ca = _parse_optional_bool(request.args.get("include_campaign_assets"), True)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            data = get_pmax_asset_groups_for_customer(
                client,
                cid,
                campaign_id=campaign_id,
                asset_group_id=asset_group_id,
                include_campaign_assets=bool(include_ca),
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **data,
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/campaign_bidding")
    def campaign_bidding():
        """Target CPA/ROAS đang cấu hình trên campaign (không phải CPA thực tế từ metrics)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_campaign_bidding_for_customers(client, [cid])
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": (
                        "target_cpa / target_roas là mục tiêu bidding đã set trên chiến dịch (hoặc portfolio). "
                        "cpa trong campaign_performance / campaign_budget_metrics là cost/conversions thực tế trong kỳ."
                    ),
                    "campaigns": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/campaign_performance")
    def campaign_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_campaign_metrics_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "reference_calendar_note": "Metrics theo định nghĩa GAQL của Google Ads cho kỳ đã chọn.",
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/customer_performance")
    def customer_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_customer_metrics_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/keyword_performance")
    def keyword_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_keyword_metrics_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/search_term_performance")
    def search_term_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_search_term_metrics_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/pmax_search_term_insights")
    def pmax_search_term_insights():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        raw_cap = (request.args.get("campaign_id") or "").strip()
        campaign_id = None
        if raw_cap:
            digits = "".join(ch for ch in raw_cap if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "campaign_id không hợp lệ."}), 400
            campaign_id = digits
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_pmax_search_term_insights_for_date_range(
                client,
                [cid],
                **_date_filter_call_kwargs(df),
                campaign_id=campaign_id,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "campaign_id": campaign_id,
                    **_date_filter_json(df),
                    "channel": "PERFORMANCE_MAX",
                    "note": (
                        "Dữ liệu từ campaign_search_term_insight; nếu campaign-level không có term "
                        "thì fallback customer_search_term_insight (Google thường chỉ trả insight id=0 ở campaign). "
                        "cost/CPA không có từ resource này (Google không hỗ trợ cost_micros)."
                    ),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/campaign_budget_metrics")
    def campaign_budget_metrics():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_campaign_budget_metrics_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "note": "daily_budget = max(amount_micros) quan sát được trong stream kỳ (xấp xỉ budget ngày hiện tại).",
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    def _micros_to_units(raw: Any) -> float | None:
        if raw is None:
            return None
        return int(raw) / 1_000_000.0

    def _budget_watch_json(row: dict) -> dict:
        return {
            "customer_id": row.get("customer_id") or "",
            "mcc_id": row.get("mcc_id") or "",
            "label": row.get("label") or "",
            "active": bool(row.get("active")),
            "daily_budget": _micros_to_units(row.get("last_total_daily_micros")) or 0.0,
            "remaining_budget": _micros_to_units(row.get("last_remaining_micros")),
            "days_remaining": row.get("last_days_remaining"),
            "status": row.get("last_status") or "",
            "last_check_at": row.get("last_check_at") or "",
            "last_error": row.get("last_error") or "",
        }

    @bp.get("/budget_alerts")
    def budget_alerts():
        """Danh sách CID tab Cảnh báo ngân sách + NS ngày / NS còn / số ngày còn (bản ghi check gần nhất)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if not database_url:
            return jsonify({"ok": False, "error": "Server chưa cấu hình DATABASE_URL."}), 503
        try:
            rows = [_budget_watch_json(r) for r in list_watch(database_url, active_only=False)]
            return jsonify({"ok": True, "count": len(rows), "rows": rows})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/budget_alerts")
    def budget_alerts_upsert():
        """Thêm/cập nhật CID vào danh sách theo dõi cảnh báo ngân sách."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if not database_url:
            return jsonify({"ok": False, "error": "Server chưa cấu hình DATABASE_URL."}), 503
        body = request.get_json(silent=True) or {}
        cid = normalize_customer_id(str(body.get("customer_id") or request.args.get("customer_id") or ""))
        mcc_id = normalize_customer_id(str(body.get("mcc_id") or request.args.get("mcc_id") or ""))
        label = str(body.get("label") or request.args.get("label") or "").strip()
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        if not mcc_id:
            mcc_id = normalize_customer_id(lookup_mcc_for_customer(database_url, cid) or "")
        if not mcc_id:
            return jsonify({"ok": False, "error": "Thiếu mcc_id và chưa có map CID→MCC."}), 400
        try:
            upsert_watch(database_url, customer_id=cid, mcc_id=mcc_id, label=label, active=True)
            return jsonify({"ok": True, "customer_id": cid, "mcc_id": mcc_id, "label": label})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.delete("/budget_alerts")
    def budget_alerts_delete():
        """Xóa CID khỏi danh sách theo dõi cảnh báo ngân sách trên Railway."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if not database_url:
            return jsonify({"ok": False, "error": "Server chưa cấu hình DATABASE_URL."}), 503
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        try:
            deleted = delete_watch(database_url, cid)
            return jsonify({"ok": True, "deleted": bool(deleted), "customer_id": cid})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/budget_runway")
    def budget_runway():
        """Live: tổng NS ngày ENABLED + NS tài khoản còn lại + số ngày còn (cùng công thức tab cảnh báo)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            ev = evaluate_budget_runway(client, cid)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": ev.customer_id,
                    "customer_name": ev.customer_name,
                    "daily_budget": ev.total_daily_micros / 1_000_000.0,
                    "remaining_budget": _micros_to_units(ev.remaining_micros),
                    "days_remaining": ev.days_remaining,
                    "status": ev.status,
                    "should_alert": ev.should_alert,
                    "message": ev.message,
                    "enabled_campaign_count": ev.enabled_campaign_count,
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    def _rec_auto_dismiss_json(row: dict) -> dict:
        return {
            "customer_id": row.get("customer_id") or "",
            "label": row.get("label") or "",
            "mcc_id": row.get("mcc_id") or "",
            "active": bool(row.get("active")),
            "last_run_at": row.get("last_run_at") or "",
            "last_run_date": row.get("last_run_date") or "",
            "last_status": row.get("last_status") or "",
            "last_error": row.get("last_error") or "",
            "last_dismissed_count": int(row.get("last_dismissed_count") or 0),
        }

    @bp.get("/recommendation_auto_dismiss")
    def recommendation_auto_dismiss_list():
        """Danh sách CID bật quét hàng ngày: dismiss đề xuất nếu có."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if not database_url:
            return jsonify({"ok": False, "error": "Server chưa cấu hình DATABASE_URL."}), 503
        cid = normalize_customer_id(request.args.get("customer_id", "") or "")
        try:
            if cid:
                row = get_auto_dismiss(database_url, cid)
                rows = [_rec_auto_dismiss_json(row)] if row else []
            else:
                rows = [_rec_auto_dismiss_json(r) for r in list_auto_dismiss(database_url, active_only=False)]
            return jsonify({"ok": True, "count": len(rows), "rows": rows})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/recommendation_auto_dismiss")
    def recommendation_auto_dismiss_upsert():
        """Bật/tắt quét hàng ngày dismiss đề xuất cho CID (chạy trên Railway, không phụ thuộc mở app)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if not database_url:
            return jsonify({"ok": False, "error": "Server chưa cấu hình DATABASE_URL."}), 503
        body = request.get_json(silent=True) or {}
        cid = normalize_customer_id(str(body.get("customer_id") or request.args.get("customer_id") or ""))
        mcc_id = normalize_customer_id(str(body.get("mcc_id") or request.args.get("mcc_id") or ""))
        label = str(body.get("label") or request.args.get("label") or "").strip()
        active_raw = body.get("active", True)
        if isinstance(active_raw, bool):
            active = active_raw
        else:
            active = str(active_raw or "").strip().lower() in ("1", "true", "yes", "on", "")
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        if not mcc_id:
            mcc_id = normalize_customer_id(lookup_mcc_for_customer(database_url, cid) or "")
        existing = get_auto_dismiss(database_url, cid)
        if not mcc_id:
            mcc_id = normalize_customer_id((existing or {}).get("mcc_id") or "")
        if not mcc_id and active:
            return jsonify({"ok": False, "error": "Thiếu mcc_id và chưa có map CID→MCC."}), 400
        try:
            upsert_auto_dismiss(
                database_url,
                customer_id=cid,
                mcc_id=mcc_id or "",
                label=label,
                active=active,
            )
            row = get_auto_dismiss(database_url, cid)
            return jsonify({"ok": True, "row": _rec_auto_dismiss_json(row) if row else {"customer_id": cid, "active": active}})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.delete("/recommendation_auto_dismiss")
    def recommendation_auto_dismiss_delete():
        """Xóa CID khỏi danh sách quét dismiss đề xuất hàng ngày."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if not database_url:
            return jsonify({"ok": False, "error": "Server chưa cấu hình DATABASE_URL."}), 503
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        try:
            deleted = delete_auto_dismiss(database_url, cid)
            return jsonify({"ok": True, "deleted": bool(deleted), "customer_id": cid})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/negative_keywords")
    def negative_keywords():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_negative_keywords_for_customer(client, [cid])
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "Danh sách cấu hình hiện tại; query date_range (nếu có) không áp dụng cho negative keywords.",
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/keyword_status")
    def keyword_status():
        """Snapshot trạng thái keyword + CPC tối đa + ước tính first-page (không phụ thuộc date_range)."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400

        raw_ag = (request.args.get("ad_group_id") or "").strip()
        ad_group_id = None
        if raw_ag:
            digits = "".join(ch for ch in raw_ag if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "ad_group_id không hợp lệ."}), 400
            ad_group_id = digits

        raw_cap = (request.args.get("campaign_id") or "").strip()
        campaign_id = None
        if raw_cap:
            digits = "".join(ch for ch in raw_cap if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "campaign_id không hợp lệ."}), 400
            campaign_id = digits

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_keyword_status_for_customer(
                client,
                [cid],
                ad_group_id=ad_group_id,
                campaign_id=campaign_id,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "ad_group_id": ad_group_id,
                    "campaign_id": campaign_id,
                    "note": (
                        "Snapshot cấu hình hiện tại (ad_group_criterion). "
                        "primary_status / primary_status_reasons / first_page_cpc ≈ cột Trạng thái UI; "
                        "cpc_bid ≈ CPC tối đa. date_range không áp dụng."
                    ),
                    "count": len(rows),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/ad_performance")
    def ad_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_ad_performance_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/ad_group_performance")
    def ad_group_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_ad_group_metrics_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/keyword_quality_score")
    def keyword_quality_score():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_keyword_quality_scores_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "note": "Giá trị *_quality_score là bucket lịch sử (enum); lấy segments.date mới nhất trong kỳ cho mỗi keyword.",
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/audience_performance")
    def audience_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_audience_performance_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/asset_performance")
    def asset_performance():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_asset_performance_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/change_history")
    def change_history():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        try:
            df = _parse_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_change_events_for_date_range(client, [cid], **_date_filter_call_kwargs(df))
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    **_date_filter_json(df),
                    "change_event_gaql_limit": CHANGE_EVENT_GAQL_LIMIT,
                    "note": (
                        "Google chỉ lưu change_event ~30 ngày; GAQL bắt buộc LIMIT "
                        f"(tối đa {CHANGE_EVENT_GAQL_LIMIT} — trần nền tảng)."
                    ),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/auction_insights")
    def auction_insights():
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400
        raw_cap = (request.args.get("campaign_id") or "").strip()
        campaign_id = None
        if raw_cap:
            digits = "".join(ch for ch in raw_cap if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "campaign_id không hợp lệ."}), 400
            campaign_id = digits
        try:
            df = _parse_auction_insight_date_filter_arg()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = get_auction_insights_for_campaigns(
                client,
                [cid],
                **_date_filter_call_kwargs(df),
                campaign_id=campaign_id,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "campaign_id": campaign_id,
                    **_date_filter_json(df),
                    "level": "campaign",
                    "channel": "SEARCH",
                    "note": (
                        "Tỷ lệ metrics là thập phân 0–1 (nhân 100 để ra %). Chỉ Search. "
                        "display_domain rỗng có thể là hàng «Bạn». Dữ liệu lịch sử phụ thuộc Google."
                    ),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    def _parse_keyword_ideas_params() -> dict[str, Any]:
        """Đọc params từ query (GET) hoặc JSON body (POST)."""
        body: dict[str, Any] = {}
        if request.method == "POST" and request.is_json:
            body = request.get_json(silent=True) or {}

        def _pick(name: str, default: Any = None) -> Any:
            if name in body and body[name] is not None:
                return body[name]
            return request.args.get(name, default)

        raw_kw = _pick("keywords", "")
        keywords: list[str] = []
        if isinstance(raw_kw, list):
            keywords = [str(x).strip() for x in raw_kw if str(x).strip()]
        elif isinstance(raw_kw, str) and raw_kw.strip():
            keywords = [p.strip() for p in raw_kw.split(",") if p.strip()]

        page_url = str(_pick("page_url", "") or "").strip()
        language_id = str(_pick("language_id", DEFAULT_KEYWORD_PLAN_LANGUAGE_ID) or DEFAULT_KEYWORD_PLAN_LANGUAGE_ID).strip()

        raw_locs = _pick("location_ids", "")
        location_ids: list[str] = []
        if isinstance(raw_locs, list):
            location_ids = [str(x).strip() for x in raw_locs if str(x).strip()]
        elif isinstance(raw_locs, str) and raw_locs.strip():
            location_ids = [p.strip() for p in raw_locs.split(",") if p.strip()]
        if not location_ids:
            location_ids = list(DEFAULT_KEYWORD_PLAN_LOCATION_IDS)

        network = str(_pick("keyword_plan_network", "GOOGLE_SEARCH_AND_PARTNERS") or "GOOGLE_SEARCH_AND_PARTNERS").strip()
        adult_raw = _pick("include_adult_keywords", False)
        if isinstance(adult_raw, bool):
            include_adult = adult_raw
        else:
            include_adult = str(adult_raw or "").strip().lower() in ("1", "true", "yes", "on")

        page_size_raw = _pick("page_size", "0")
        try:
            page_size = int(page_size_raw or 0)
        except (TypeError, ValueError):
            page_size = 0

        return {
            "keywords": keywords,
            "page_url": page_url,
            "language_id": language_id,
            "location_ids": location_ids,
            "keyword_plan_network": network,
            "include_adult_keywords": include_adult,
            "page_size": page_size,
        }

    def _generate_keyword_ideas_handler():
        err = _mcp_auth_error_response()
        if err:
            return err
        body = request.get_json(silent=True) if request.method == "POST" else None
        body = body if isinstance(body, dict) else {}
        cid = normalize_customer_id(
            str(request.args.get("customer_id", "") or body.get("customer_id", "") or "")
        )
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400

        raw_mcc = str(request.args.get("mcc_id", "") or body.get("mcc_id", "") or "").strip()
        if raw_mcc:
            mcc_id, mcc_resolved_via = normalize_customer_id(raw_mcc), "query_param"
        elif database_url:
            mapped = lookup_mcc_for_customer(database_url, cid)
            if mapped:
                mcc_id, mcc_resolved_via = normalize_customer_id(mapped), "db_map"
            else:
                mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=False)
                if not mcc_id:
                    return jsonify({"ok": False, "error": _MCC_ERR}), 400
        else:
            mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=False)
            if not mcc_id:
                return jsonify({"ok": False, "error": _MCC_ERR}), 400

        try:
            params = _parse_keyword_ideas_params()
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        if not params["keywords"] and not params["page_url"]:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần keywords (seed, cách nhau bởi dấu phẩy) hoặc page_url.",
                }
            ), 400
        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = generate_keyword_ideas(client, cid, **params)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "seed_keywords": params["keywords"],
                    "page_url": params["page_url"] or None,
                    "language_id": params["language_id"],
                    "location_ids": params["location_ids"],
                    "keyword_plan_network": params["keyword_plan_network"],
                    "include_adult_keywords": params["include_adult_keywords"],
                    "note": (
                        "Tương đương Keyword Planner «Khám phá các từ khóa mới» "
                        "(KeywordPlanIdeaService.GenerateKeywordIdeas). "
                        "Bid đơn vị tiền tài khoản. Mặc định language=1040 (VI), location=2704 (VN)."
                    ),
                    "count": len(rows),
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/generate_keyword_ideas")
    def generate_keyword_ideas_get():
        return _generate_keyword_ideas_handler()

    @bp.post("/generate_keyword_ideas")
    def generate_keyword_ideas_post():
        return _generate_keyword_ideas_handler()

    def _resolve_customer_mcc_from_request(body: dict[str, Any]) -> tuple[str, str, str] | tuple[None, None, Any]:
        cid = normalize_customer_id(
            str(request.args.get("customer_id", "") or body.get("customer_id", "") or "")
        )
        if not cid:
            return None, None, (jsonify({"ok": False, "error": "Thiếu customer_id."}), 400)

        raw_mcc = str(request.args.get("mcc_id", "") or body.get("mcc_id", "") or "").strip()
        if raw_mcc:
            mcc_id, mcc_resolved_via = normalize_customer_id(raw_mcc), "query_param"
        elif database_url:
            mapped = lookup_mcc_for_customer(database_url, cid)
            if mapped:
                mcc_id, mcc_resolved_via = normalize_customer_id(mapped), "db_map"
            else:
                mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=False)
                if not mcc_id:
                    return None, None, (jsonify({"ok": False, "error": _MCC_ERR}), 400)
        else:
            mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=False)
            if not mcc_id:
                return None, None, (jsonify({"ok": False, "error": _MCC_ERR}), 400)
        return cid, mcc_id, mcc_resolved_via

    def _parse_optional_bool(raw: Any, default: Optional[bool] = None) -> Optional[bool]:
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return default
        if isinstance(raw, bool):
            return raw
        s = str(raw).strip().lower()
        if s in ("1", "true", "yes", "on"):
            return True
        if s in ("0", "false", "no", "off"):
            return False
        raise ValueError(f"Giá trị boolean không hợp lệ: {raw!r}.")

    def _parse_string_list(raw: Any) -> list[str]:
        if isinstance(raw, list):
            return [str(x).strip() for x in raw if str(x).strip()]
        if isinstance(raw, str) and raw.strip():
            return [p.strip() for p in raw.split(",") if p.strip()]
        return []

    def _parse_rsa_text_items(raw: Any) -> list[Any]:
        if isinstance(raw, list):
            out: list[Any] = []
            for item in raw:
                if isinstance(item, dict):
                    txt = str(item.get("text", "") or "").strip()
                    if txt:
                        cleaned = dict(item)
                        cleaned["text"] = txt
                        out.append(cleaned)
                else:
                    s = str(item or "").strip()
                    if s:
                        out.append(s)
            return out
        if isinstance(raw, str) and raw.strip():
            return [p.strip() for p in raw.split(",") if p.strip()]
        return []

    def _parse_non_neg_int(raw: Any, default: int = 0) -> int:
        if raw in (None, "", False):
            return default
        try:
            return max(0, int(raw))
        except (TypeError, ValueError) as e:
            raise ValueError(f"pin_headline_count không hợp lệ: {raw!r}.") from e

    def _parse_keyword_specs(raw: Any) -> list[dict[str, str]]:
        if isinstance(raw, list):
            out: list[dict[str, str]] = []
            for item in raw:
                if isinstance(item, dict):
                    text = str(item.get("text", "") or "").strip()
                    if text:
                        out.append(
                            {
                                "text": text,
                                "match_type": str(item.get("match_type", "PHRASE") or "PHRASE"),
                            }
                        )
                elif str(item).strip():
                    out.append({"text": str(item).strip(), "match_type": "PHRASE"})
            return out
        if isinstance(raw, str) and raw.strip():
            return [{"text": p.strip(), "match_type": "PHRASE"} for p in raw.split(",") if p.strip()]
        return []

    def _parse_keyword_update_specs(raw: Any) -> list[dict[str, Any]]:
        if not isinstance(raw, list):
            return []
        out: list[dict[str, Any]] = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            spec: dict[str, Any] = {}
            crit = str(item.get("criterion_id", "") or "").strip().replace("-", "")
            if crit:
                spec["criterion_id"] = crit
            text = str(item.get("text", "") or item.get("keyword_text", "") or "").strip()
            if text:
                spec["text"] = text
                spec["match_type"] = str(item.get("match_type", "PHRASE") or "PHRASE")
            cpc_raw = item.get("cpc_bid", item.get("default_cpc"))
            if cpc_raw not in (None, "", 0, "0"):
                spec["cpc_bid"] = float(cpc_raw)
            st = item.get("status")
            if st:
                spec["status"] = str(st).strip().upper()
            if spec:
                out.append(spec)
        return out

    def _parse_sitelink_specs(raw: Any) -> list[dict[str, str]]:
        if not isinstance(raw, list):
            return []
        out: list[dict[str, str]] = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            link_text = str(item.get("link_text", "") or item.get("text", "") or "").strip()
            final_url = str(item.get("final_url", "") or item.get("url", "") or "").strip()
            if not link_text or not final_url:
                continue
            out.append(
                {
                    "link_text": link_text,
                    "final_url": final_url,
                    "description1": str(item.get("description1", "") or "").strip(),
                    "description2": str(item.get("description2", "") or "").strip(),
                }
            )
        return out

    def _parse_create_campaign_body(body: dict[str, Any]) -> dict[str, Any]:
        campaign_type = str(body.get("campaign_type", "") or "").strip().upper()
        campaign_name = str(body.get("campaign_name", "") or "").strip()
        if not campaign_type:
            raise ValueError("Thiếu campaign_type (SEARCH hoặc PERFORMANCE_MAX).")
        if not campaign_name:
            raise ValueError("Thiếu campaign_name.")

        try:
            daily_budget = float(body.get("daily_budget", 0) or 0)
        except (TypeError, ValueError) as e:
            raise ValueError("daily_budget không hợp lệ.") from e
        if daily_budget <= 0:
            raise ValueError("daily_budget phải > 0.")

        target_cpa_raw = body.get("target_cpa")
        target_cpa: float | None = None
        if target_cpa_raw not in (None, "", 0, "0"):
            target_cpa = float(target_cpa_raw)

        default_cpc_raw = body.get("default_cpc")
        default_cpc: float | None = None
        if default_cpc_raw not in (None, "", 0, "0"):
            default_cpc = float(default_cpc_raw)

        max_cpc_raw = body.get("max_cpc_ceiling", body.get("cpc_bid_ceiling"))
        max_cpc_ceiling: float | None = None
        if max_cpc_raw not in (None, "", 0, "0"):
            max_cpc_ceiling = float(max_cpc_raw)

        bidding_strategy = str(body.get("bidding_strategy", "") or "").strip() or None

        geo_ids: list[int] = []
        raw_geo = body.get("geo_target_constant_ids", body.get("location_ids"))
        if isinstance(raw_geo, list):
            for g in raw_geo:
                if str(g).strip().isdigit():
                    geo_ids.append(int(str(g).strip()))
        elif isinstance(raw_geo, str) and raw_geo.strip():
            for part in raw_geo.split(","):
                part = part.strip()
                if part.isdigit():
                    geo_ids.append(int(part))

        enable_raw = body.get("enable_campaign", False)
        if isinstance(enable_raw, bool):
            enable_campaign = enable_raw
        else:
            enable_campaign = str(enable_raw or "").strip().lower() in ("1", "true", "yes", "on")

        keywords_raw = body.get("keywords")
        if not keywords_raw and body.get("keywords_json"):
            raw_kw_json = body.get("keywords_json")
            if isinstance(raw_kw_json, str) and raw_kw_json.strip():
                try:
                    keywords_raw = json.loads(raw_kw_json)
                except json.JSONDecodeError as e:
                    raise ValueError(f"keywords_json không hợp lệ: {e}") from e
            elif isinstance(raw_kw_json, list):
                keywords_raw = raw_kw_json

        target_search_network = _parse_optional_bool(body.get("target_search_network"), default=False)
        target_content_network = _parse_optional_bool(body.get("target_content_network"), default=False)
        positive_geo_target_type = str(body.get("positive_geo_target_type", "PRESENCE") or "PRESENCE").strip() or "PRESENCE"

        raw_sched = body.get("ad_schedules")
        if raw_sched in (None, "") and body.get("ad_schedules_json"):
            raw_sched = body.get("ad_schedules_json")
        try:
            ad_schedules = parse_ad_schedule_specs(raw_sched) if raw_sched not in (None, "") else None
        except GoogleAdsHelperError as e:
            raise ValueError(str(e)) from e

        return {
            "campaign_type": campaign_type,
            "campaign_name": campaign_name,
            "daily_budget": daily_budget,
            "target_cpa": target_cpa,
            "default_cpc": default_cpc,
            "max_cpc_ceiling": max_cpc_ceiling,
            "bidding_strategy": bidding_strategy,
            "geo_target_constant_ids": geo_ids or None,
            "enable_campaign": enable_campaign,
            "final_url": str(body.get("final_url", "") or "").strip(),
            "ad_group_name": str(body.get("ad_group_name", "") or "").strip() or None,
            "headlines": _parse_rsa_text_items(body.get("headlines")),
            "long_headlines": _parse_string_list(body.get("long_headlines")),
            "descriptions": _parse_rsa_text_items(body.get("descriptions")),
            "keywords": _parse_keyword_specs(keywords_raw),
            "business_name": str(body.get("business_name", "") or "").strip() or "Local Service Business",
            "target_search_network": bool(target_search_network),
            "target_content_network": bool(target_content_network),
            "positive_geo_target_type": positive_geo_target_type,
            "ad_schedules": ad_schedules,
            "pin_headline_count": _parse_non_neg_int(body.get("pin_headline_count"), 0),
            "path1": str(body.get("path1", "") or "").strip() or None,
            "path2": str(body.get("path2", "") or "").strip() or None,
        }

    @bp.post("/create_campaign")
    def create_campaign():
        """
        Tạo campaign mới (mutate). Hỗ trợ SEARCH (đủ ad group + keywords + RSA) và PERFORMANCE_MAX.
        Mặc định PAUSED trừ khi enable_campaign=true.
        """
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        try:
            params = _parse_create_campaign_body(body)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        ctype = params["campaign_type"]
        if ctype in ("SEARCH", "SEARCH_NETWORK"):
            if not params["final_url"]:
                return jsonify({"ok": False, "error": "SEARCH cần final_url."}), 400
            if len(params["headlines"]) < 3:
                return jsonify({"ok": False, "error": "SEARCH cần ít nhất 3 headlines."}), 400
            if len(params["descriptions"]) < 2:
                return jsonify({"ok": False, "error": "SEARCH cần ít nhất 2 descriptions."}), 400
            if not params["keywords"]:
                return jsonify({"ok": False, "error": "SEARCH cần keywords (mảng {text, match_type})."}), 400
            bs = (params.get("bidding_strategy") or "").upper()
            if bs == "MANUAL_CPC" and not params.get("default_cpc"):
                return jsonify({"ok": False, "error": "MANUAL_CPC cần default_cpc > 0."}), 400
            if bs == "TARGET_CPA" and not params.get("target_cpa"):
                return jsonify({"ok": False, "error": "TARGET_CPA cần target_cpa > 0."}), 400
        elif ctype in ("PERFORMANCE_MAX", "PMAX", "PERFORMANCEMAX"):
            if not params["final_url"]:
                return jsonify({"ok": False, "error": "PERFORMANCE_MAX cần final_url."}), 400
            if params["headlines"]:
                if len(params["headlines"]) < 3:
                    return jsonify({"ok": False, "error": "PMax cần ít nhất 3 headlines."}), 400
                if len(params["descriptions"]) < 2:
                    return jsonify({"ok": False, "error": "PMax cần ít nhất 2 descriptions khi truyền headlines."}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = create_campaign_for_customer(client, cid, **params)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": (
                        "Campaign mới tạo ở trạng thái PAUSED (trừ khi enable_campaign=true với Search). "
                        "SEARCH: ad group + keywords + RSA. bidding_strategy: MANUAL_CPC | MAXIMIZE_CLICKS | "
                        "MAXIMIZE_CONVERSIONS | TARGET_CPA; max_cpc_ceiling = trần CPC (MAXIMIZE_CLICKS), "
                        "default_cpc chỉ cho MANUAL_CPC. PMax: text assets từ headlines/descriptions. "
                        "Số tiền theo đơn vị tiền tệ tài khoản Google Ads."
                    ),
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502
        except Exception as e:
            return jsonify({"ok": False, "error": f"Lỗi server create_campaign: {e}"}), 500

    @bp.post("/add_negative_keywords")
    def add_negative_keywords_route():
        """Thêm từ khóa phủ định lên campaign hoặc ad group có sẵn."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        level = str(body.get("level", "") or "").strip().lower()
        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        keywords = _parse_keyword_specs(body.get("keywords"))

        if level not in ("campaign", "ad_group"):
            return jsonify({"ok": False, "error": "level phải là campaign hoặc ad_group."}), 400
        if not campaign_id:
            return jsonify({"ok": False, "error": "Thiếu campaign_id."}), 400
        if level == "ad_group" and not ad_group_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id khi level=ad_group."}), 400
        if not keywords:
            return jsonify({"ok": False, "error": "Cần keywords (mảng {text, match_type})."}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = add_negative_keywords(
                client,
                cid,
                level=level,
                campaign_id=campaign_id,
                ad_group_id=ad_group_id or None,
                keywords=keywords,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/add_campaign_extensions")
    def add_campaign_extensions_route():
        """Gắn Sitelink, Callout, Call, Structured Snippet ở cấp customer / campaign / ad_group."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        level = str(body.get("level", "campaign") or "campaign").strip().lower()
        if level in ("account", "customer_level"):
            level = "customer"
        if level not in ("customer", "campaign", "ad_group"):
            return jsonify(
                {"ok": False, "error": "level phải là customer, campaign hoặc ad_group."}
            ), 400

        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())

        if level == "campaign" and not campaign_id:
            return jsonify({"ok": False, "error": "Thiếu campaign_id khi level=campaign."}), 400
        if level == "ad_group" and not ad_group_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id khi level=ad_group."}), 400

        sitelinks = _parse_sitelink_specs(body.get("sitelinks"))
        if not sitelinks and body.get("sitelinks_json"):
            raw_sl = body.get("sitelinks_json")
            if isinstance(raw_sl, str) and raw_sl.strip():
                try:
                    sitelinks = _parse_sitelink_specs(json.loads(raw_sl))
                except json.JSONDecodeError as e:
                    return jsonify({"ok": False, "error": f"sitelinks_json không hợp lệ: {e}"}), 400
            elif isinstance(raw_sl, list):
                sitelinks = _parse_sitelink_specs(raw_sl)

        callouts = _parse_string_list(body.get("callouts"))
        if not callouts and body.get("callouts_json"):
            raw_co = body.get("callouts_json")
            if isinstance(raw_co, str) and raw_co.strip():
                try:
                    parsed = json.loads(raw_co)
                except json.JSONDecodeError as e:
                    return jsonify({"ok": False, "error": f"callouts_json không hợp lệ: {e}"}), 400
                callouts = _parse_string_list(parsed)
            elif isinstance(raw_co, list):
                callouts = _parse_string_list(raw_co)

        snippet_locale = str(
            body.get("snippet_locale", "") or body.get("structured_snippet_locale", "") or "vi"
        ).strip() or "vi"

        structured_snippets_raw = body.get("structured_snippets")
        if structured_snippets_raw is None and body.get("structured_snippets_json"):
            raw_sn = body.get("structured_snippets_json")
            if isinstance(raw_sn, str) and raw_sn.strip():
                try:
                    structured_snippets_raw = json.loads(raw_sn)
                except json.JSONDecodeError as e:
                    return jsonify(
                        {"ok": False, "error": f"structured_snippets_json không hợp lệ: {e}"}
                    ), 400
            elif isinstance(raw_sn, list):
                structured_snippets_raw = raw_sn
        # Cho phép 1 object thay vì list
        if isinstance(structured_snippets_raw, dict):
            structured_snippets_raw = [structured_snippets_raw]

        try:
            structured_snippets = parse_structured_snippet_specs(
                structured_snippets_raw, prefer_locale=snippet_locale
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        phone_number = ""
        phone_country_code = "VN"
        call_raw = body.get("call") or body.get("phone")
        if isinstance(call_raw, dict):
            phone_number = str(call_raw.get("phone_number", "") or call_raw.get("number", "") or "").strip()
            phone_country_code = str(call_raw.get("country_code", "VN") or "VN").strip()
        elif isinstance(call_raw, str):
            phone_number = call_raw.strip()
        if not phone_number:
            phone_number = str(body.get("phone_number", "") or "").strip()
        if body.get("phone_country_code"):
            phone_country_code = str(body.get("phone_country_code") or "VN").strip()

        if not sitelinks and not callouts and not structured_snippets and not phone_number:
            return jsonify(
                {
                    "ok": False,
                    "error": (
                        "Cần ít nhất một trong: sitelinks, callouts, "
                        "structured_snippets, call/phone_number."
                    ),
                }
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = add_campaign_extensions(
                client,
                cid,
                campaign_id,
                level=level,
                ad_group_id=ad_group_id or None,
                sitelinks=sitelinks,
                callouts=callouts,
                structured_snippets=structured_snippets,
                phone_number=phone_number,
                phone_country_code=phone_country_code,
                snippet_locale=snippet_locale,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": (
                        "level=customer → CustomerAsset; campaign → CampaignAsset; "
                        "ad_group → AdGroupAsset. Callout dùng callout_text. "
                        "Structured Snippet: header EN/VI (vd Dịch vụ / Service catalog), "
                        "values 3–10 mục, mỗi mục ≤ 25 ký tự."
                    ),
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/remove_extensions")
    def remove_extensions_route():
        """Xóa asset extension links (Sitelink / Callout / Structured Snippet / Call) ở cấp customer / campaign / ad_group."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        level = str(body.get("level", "campaign") or "campaign").strip().lower()
        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        asset_types = _parse_string_list(body.get("asset_types"))
        raw_rns = body.get("resource_names")
        if raw_rns is None and body.get("resource_names_json"):
            try:
                raw_rns = json.loads(str(body.get("resource_names_json")))
            except json.JSONDecodeError as e:
                return jsonify({"ok": False, "error": f"resource_names_json không hợp lệ: {e}"}), 400
        resource_names = _parse_string_list(raw_rns) if raw_rns is not None else []

        if not asset_types and not resource_names:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần truyền asset_types (vd ['SITELINK','CALLOUT','STRUCTURED_SNIPPET']) hoặc resource_names.",
                }
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = remove_extensions(
                client,
                cid,
                level=level,
                campaign_id=campaign_id,
                ad_group_id=ad_group_id,
                asset_types=asset_types or None,
                resource_names=resource_names or None,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/add_ad_group")
    def add_ad_group_route():
        """Thêm ad group Search (+ keywords + RSA) vào campaign Search có sẵn."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        ad_group_name = str(body.get("ad_group_name", "") or "").strip()
        final_url = str(body.get("final_url", "") or "").strip()
        headlines = _parse_rsa_text_items(body.get("headlines"))
        descriptions = _parse_rsa_text_items(body.get("descriptions"))
        keywords = _parse_keyword_specs(body.get("keywords"))
        try:
            pin_headline_count = _parse_non_neg_int(body.get("pin_headline_count"), 0)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        path1 = str(body.get("path1", "") or "").strip() or None
        path2 = str(body.get("path2", "") or "").strip() or None

        default_cpc: float | None = None
        raw_cpc = body.get("default_cpc")
        if raw_cpc not in (None, "", 0, "0"):
            default_cpc = float(raw_cpc)

        enable_raw = body.get("enable_ad_group", True)
        if isinstance(enable_raw, bool):
            enable_ad_group = enable_raw
        else:
            enable_ad_group = str(enable_raw or "").strip().lower() in ("1", "true", "yes", "on")

        if not campaign_id:
            return jsonify({"ok": False, "error": "Thiếu campaign_id."}), 400
        if not ad_group_name:
            return jsonify({"ok": False, "error": "Thiếu ad_group_name."}), 400
        if not final_url:
            return jsonify({"ok": False, "error": "Thiếu final_url."}), 400
        if len(headlines) < 3:
            return jsonify({"ok": False, "error": "Cần ít nhất 3 headlines."}), 400
        if len(descriptions) < 2:
            return jsonify({"ok": False, "error": "Cần ít nhất 2 descriptions."}), 400
        if not keywords:
            return jsonify({"ok": False, "error": "Cần keywords (mảng {text, match_type})."}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = add_search_ad_group_to_campaign(
                client,
                cid,
                campaign_id,
                ad_group_name=ad_group_name,
                final_url=final_url,
                headlines=headlines,
                descriptions=descriptions,
                keywords=keywords,
                default_cpc=default_cpc,
                enable_ad_group=enable_ad_group,
                pin_headline_count=pin_headline_count,
                path1=path1,
                path2=path2,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "campaign_id": campaign_id,
                    "note": (
                        "Chỉ campaign Search. default_cpc chỉ dùng khi campaign MANUAL_CPC; "
                        "MAXIMIZE_CLICKS/CONVERSIONS thì bỏ default_cpc."
                    ),
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/update_responsive_search_ad")
    def update_responsive_search_ad_route():
        """Cập nhật RSA: headlines, descriptions, final_url, status."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        ad_id = "".join(ch for ch in str(body.get("ad_id", "") or "") if ch.isdigit())
        final_url = str(body.get("final_url", "") or "").strip()
        headlines = _parse_rsa_text_items(body.get("headlines"))
        descriptions = _parse_rsa_text_items(body.get("descriptions"))
        status = str(body.get("status", "") or "").strip().upper() or None
        path1 = str(body.get("path1", "") or "").strip() or None
        path2 = str(body.get("path2", "") or "").strip() or None
        try:
            pin_headline_count = _parse_non_neg_int(body.get("pin_headline_count"), 0)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        if not ad_group_id or not ad_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id hoặc ad_id."}), 400
        if not final_url and not headlines and not descriptions and not status and not path1 and not path2:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần ít nhất một field: final_url, headlines, descriptions, path1, path2 hoặc status.",
                }
            ), 400
        if headlines and len(headlines) < 3:
            return jsonify({"ok": False, "error": "headlines cần ít nhất 3 dòng khi cập nhật."}), 400
        if descriptions and len(descriptions) < 2:
            return jsonify({"ok": False, "error": "descriptions cần ít nhất 2 dòng khi cập nhật."}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = update_responsive_search_ad(
                client,
                cid,
                ad_group_id,
                ad_id,
                final_url=final_url or None,
                headlines=headlines or None,
                descriptions=descriptions or None,
                status=status,
                pin_headline_count=pin_headline_count,
                path1=path1,
                path2=path2,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": (
                        "ad_id từ ads_get_ad_performance. "
                        "headlines/descriptions/final_url dùng AdService; status dùng AdGroupAdService."
                    ),
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/update_ad_group")
    def update_ad_group_route():
        """Cập nhật ad group Search: tên, status, default_cpc (MANUAL_CPC)."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        ad_group_name = str(body.get("ad_group_name", "") or "").strip() or None
        status = str(body.get("status", "") or "").strip().upper() or None

        default_cpc: float | None = None
        raw_cpc = body.get("default_cpc")
        if raw_cpc not in (None, "", 0, "0"):
            default_cpc = float(raw_cpc)

        if not ad_group_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id."}), 400
        if not ad_group_name and not status and default_cpc is None:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần ít nhất một field: ad_group_name, status hoặc default_cpc.",
                }
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = update_ad_group(
                client,
                cid,
                ad_group_id,
                ad_group_name=ad_group_name,
                status=status,
                default_cpc=default_cpc,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "default_cpc chỉ áp dụng khi campaign MANUAL_CPC.",
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/add_keywords")
    def add_keywords_route():
        """Thêm keyword mới vào ad group Search có sẵn."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        keywords = _parse_keyword_specs(body.get("keywords"))
        if not keywords and body.get("keywords_json"):
            raw_kw_json = body.get("keywords_json")
            if isinstance(raw_kw_json, str) and raw_kw_json.strip():
                try:
                    keywords = _parse_keyword_specs(json.loads(raw_kw_json))
                except json.JSONDecodeError as e:
                    return jsonify({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}), 400
            elif isinstance(raw_kw_json, list):
                keywords = _parse_keyword_specs(raw_kw_json)

        default_cpc: float | None = None
        raw_cpc = body.get("default_cpc")
        if raw_cpc not in (None, "", 0, "0"):
            default_cpc = float(raw_cpc)

        if not ad_group_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id."}), 400
        if not keywords:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần keywords: [{text, match_type?, cpc_bid?}].",
                }
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = add_keywords_to_ad_group(
                client,
                cid,
                ad_group_id,
                keywords,
                default_cpc=default_cpc,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "Thêm keyword vào ad group có sẵn. default_cpc/cpc_bid chỉ khi campaign MANUAL_CPC.",
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/remove_keywords")
    def remove_keywords_route():
        """Xóa keyword khỏi ad group (REMOVE)."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        keywords = _parse_keyword_update_specs(body.get("keywords"))
        if not keywords and body.get("keywords_json"):
            raw_kw_json = body.get("keywords_json")
            if isinstance(raw_kw_json, str) and raw_kw_json.strip():
                try:
                    keywords = _parse_keyword_update_specs(json.loads(raw_kw_json))
                except json.JSONDecodeError as e:
                    return jsonify({"ok": False, "error": f"keywords_json không hợp lệ: {e}"}), 400
            elif isinstance(raw_kw_json, list):
                keywords = _parse_keyword_update_specs(raw_kw_json)

        if not ad_group_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id."}), 400
        if not keywords:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần keywords: [{criterion_id?}] hoặc [{text, match_type?}].",
                }
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = remove_keywords_from_ad_group(client, cid, ad_group_id, keywords)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "Xóa hẳn keyword (REMOVE). Muốn tạm tắt dùng ads_update_keyword_bids status=PAUSED.",
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/update_keyword_bids")
    def update_keyword_bids_route():
        """Cập nhật bid/status keyword trong ad group."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        ad_group_id = "".join(ch for ch in str(body.get("ad_group_id", "") or "") if ch.isdigit())
        keywords = _parse_keyword_update_specs(body.get("keywords"))

        if not ad_group_id:
            return jsonify({"ok": False, "error": "Thiếu ad_group_id."}), 400
        if not keywords:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần keywords: [{criterion_id?, text?, match_type?, cpc_bid?, status?}].",
                }
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = update_keyword_bids(client, cid, ad_group_id, keywords)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "criterion_id từ ads_get_keyword_status; cpc_bid chỉ khi campaign MANUAL_CPC.",
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/update_campaign")
    def update_campaign_route():
        """Cập nhật campaign: tên, status, Search Partners, Mạng Hiển thị, vị trí PRESENCE và Lịch quảng cáo."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        campaign_name = str(body.get("campaign_name", "") or "").strip() or None
        status = str(body.get("status", "") or "").strip().upper() or None
        positive_geo_target_type = str(body.get("positive_geo_target_type", "") or "").strip() or None

        try:
            target_search_network = _parse_optional_bool(body.get("target_search_network"), default=None)
            target_content_network = _parse_optional_bool(body.get("target_content_network"), default=None)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        raw_sched = body.get("ad_schedules")
        if raw_sched in (None, "") and body.get("ad_schedules_json"):
            raw_sched = body.get("ad_schedules_json")
        ad_schedules = None
        if raw_sched not in (None, ""):
            try:
                ad_schedules = parse_ad_schedule_specs(raw_sched)
            except GoogleAdsHelperError as e:
                return jsonify({"ok": False, "error": str(e)}), 400

        if not campaign_id:
            return jsonify({"ok": False, "error": "Thiếu campaign_id."}), 400
        if (
            not campaign_name
            and not status
            and target_search_network is None
            and target_content_network is None
            and not positive_geo_target_type
            and ad_schedules is None
        ):
            return jsonify(
                {
                    "ok": False,
                    "error": (
                        "Cần ít nhất một field: campaign_name, status, target_search_network, "
                        "target_content_network, positive_geo_target_type hoặc ad_schedules."
                    ),
                }
            ), 400
        if status and status not in ("ENABLED", "PAUSED", "REMOVED"):
            return jsonify(
                {"ok": False, "error": "status phải là ENABLED, PAUSED hoặc REMOVED."}
            ), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = update_campaign(
                client,
                cid,
                campaign_id,
                campaign_name=campaign_name,
                status=status,
                target_search_network=target_search_network,
                target_content_network=target_content_network,
                positive_geo_target_type=positive_geo_target_type,
                ad_schedules=ad_schedules,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": (
                        "status=REMOVED = xóa vĩnh viễn trên Google Ads (không hoàn tác qua API). "
                        "PAUSED chỉ tạm dừng chi tiêu."
                    ),
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/set_ad_schedule")
    def set_ad_schedule_route():
        """Cài đặt hoặc thay thế lịch chạy quảng cáo (Ad Schedule) cho campaign."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        if not campaign_id:
            return jsonify({"ok": False, "error": "Thiếu campaign_id."}), 400

        raw_sched = body.get("ad_schedules")
        if raw_sched in (None, "") and body.get("ad_schedules_json"):
            raw_sched = body.get("ad_schedules_json")
        try:
            replace_existing = _parse_optional_bool(body.get("replace_existing"), default=True)
            schedules = parse_ad_schedule_specs(raw_sched)
        except (ValueError, GoogleAdsHelperError) as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = set_campaign_ad_schedule(
                client,
                cid,
                campaign_id,
                ad_schedules=schedules,
                replace_existing=bool(replace_existing),
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/update_campaign_budget")
    def update_campaign_budget_route():
        """Đổi ngân sách ngày của campaign."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        campaign_id = "".join(ch for ch in str(body.get("campaign_id", "") or "") if ch.isdigit())
        try:
            daily_budget = float(body.get("daily_budget", 0) or 0)
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "daily_budget không hợp lệ."}), 400

        if not campaign_id:
            return jsonify({"ok": False, "error": "Thiếu campaign_id."}), 400
        if daily_budget <= 0:
            return jsonify({"ok": False, "error": "daily_budget phải > 0."}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = update_campaign_budget(client, cid, campaign_id, daily_budget=daily_budget)
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "Số tiền theo đơn vị tiền tệ tài khoản (vd VND).",
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/recommendations")
    def recommendations():
        """Liệt kê đề xuất (Đề xuất / Recommendations) trên tài khoản."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400

        raw_cap = (request.args.get("campaign_id") or "").strip()
        campaign_id = None
        if raw_cap:
            digits = "".join(ch for ch in raw_cap if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "campaign_id không hợp lệ."}), 400
            campaign_id = digits

        recommendation_type = str(request.args.get("recommendation_type", "") or "").strip() or None
        include_raw = request.args.get("include_dismissed", False)
        if isinstance(include_raw, bool):
            include_dismissed = include_raw
        else:
            include_dismissed = str(include_raw or "").strip().lower() in ("1", "true", "yes", "on")

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            rows = list_recommendations_for_customer(
                client,
                cid,
                campaign_id=campaign_id,
                recommendation_type=recommendation_type,
                include_dismissed=include_dismissed,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": "resource_name / recommendation_id dùng cho POST /dismiss_recommendations.",
                    "rows": [asdict(r) for r in rows],
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.get("/optimization_score")
    def optimization_score():
        """Điểm tối ưu hóa (Optimization score %) của tài khoản và từng campaign."""
        err = _mcp_auth_error_response()
        if err:
            return err
        cid = normalize_customer_id(request.args.get("customer_id", ""))
        if not cid:
            return jsonify({"ok": False, "error": "Thiếu customer_id."}), 400
        mcc_id, mcc_resolved_via = _resolve_mcc_pair(use_db_lookup=True)
        if not mcc_id:
            return jsonify({"ok": False, "error": _MCC_ERR}), 400

        raw_cap = (request.args.get("campaign_id") or "").strip()
        campaign_id = None
        if raw_cap:
            digits = "".join(ch for ch in raw_cap if ch.isdigit())
            if not digits:
                return jsonify({"ok": False, "error": "campaign_id không hợp lệ."}), 400
            campaign_id = digits

        paused_raw = request.args.get("include_paused", True)
        if isinstance(paused_raw, bool):
            include_paused = paused_raw
        else:
            include_paused = str(paused_raw or "").strip().lower() not in ("0", "false", "no", "off")

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = get_optimization_score(
                client,
                cid,
                campaign_id=campaign_id,
                include_paused=include_paused,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "note": (
                        "optimization_score: 0–1; optimization_score_percent: %. "
                        "null = Google không tính điểm cho tài khoản/campaign đó."
                    ),
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/dismiss_recommendations")
    def dismiss_recommendations_route():
        """Bỏ qua (dismiss) đề xuất Google Ads."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        resource_names: list[str] = []
        raw_list = body.get("resource_names", body.get("recommendations", body.get("recommendation_ids")))
        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, dict):
                    rn = str(item.get("resource_name", "") or item.get("recommendation_id", "") or "").strip()
                else:
                    rn = str(item or "").strip()
                if rn:
                    resource_names.append(rn)
        elif isinstance(raw_list, str) and raw_list.strip():
            resource_names = [p.strip() for p in raw_list.split(",") if p.strip()]

        single = str(body.get("resource_name", "") or body.get("recommendation_id", "") or "").strip()
        if single:
            resource_names.append(single)

        dismiss_all_raw = body.get("dismiss_all", False)
        if isinstance(dismiss_all_raw, bool):
            dismiss_all = dismiss_all_raw
        else:
            dismiss_all = str(dismiss_all_raw or "").strip().lower() in ("1", "true", "yes", "on")

        if not resource_names and not dismiss_all:
            return jsonify(
                {
                    "ok": False,
                    "error": "Cần resource_names (mảng), resource_name / recommendation_id, hoặc dismiss_all=true. Lấy từ GET /recommendations.",
                }
            ), 400

        partial_raw = body.get("partial_failure", True)
        if isinstance(partial_raw, bool):
            partial_failure = partial_raw
        else:
            partial_failure = str(partial_raw or "").strip().lower() in ("1", "true", "yes", "on", "")

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            if dismiss_all:
                result = dismiss_all_recommendations(client, cid, partial_failure=partial_failure)
            else:
                result = dismiss_recommendations(
                    client,
                    cid,
                    resource_names,
                    partial_failure=partial_failure,
                )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "dismiss_all": dismiss_all,
                    "note": "Đã bỏ qua đề xuất (dismiss). Không áp dụng thay đổi quảng cáo.",
                    "result": asdict(result),
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    @bp.post("/cid_mcc_sync")
    def cid_mcc_sync_route():
        """Đồng bộ ngay map CID→MCC từ danh sách tài khoản con của từng MCC đã cấu hình."""
        err = _mcp_auth_error_response()
        if err:
            return err
        if run_cid_sync is None:
            return jsonify({"ok": False, "error": "Server chưa bật đồng bộ CID↔MCC."}), 503
        try:
            result = run_cid_sync()
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 502
        if result.get("busy"):
            return jsonify(result), 409
        if not result.get("results") and result.get("error"):
            return jsonify(result), 503
        # Lỗi từng MCC nằm trong results; vẫn trả 200 để app hiển thị chi tiết.
        return jsonify({**result, "ok": True, "all_ok": bool(result.get("ok"))})

    @bp.post("/pmax_asset_group/update")
    def update_pmax_asset_group_route():
        """Cập nhật PMax Asset Group (final_urls, path1/path2, text assets, Search Themes, asset_automation_settings)."""
        err = _mcp_auth_error_response()
        if err:
            return err

        body = request.get_json(silent=True) if request.is_json else {}
        body = body if isinstance(body, dict) else {}

        resolved = _resolve_customer_mcc_from_request(body)
        if resolved[0] is None:
            return resolved[2]
        cid, mcc_id, mcc_resolved_via = resolved

        asset_group_id = "".join(ch for ch in str(body.get("asset_group_id", "") or "") if ch.isdigit())
        if not asset_group_id:
            return jsonify({"ok": False, "error": "Thiếu asset_group_id hợp lệ."}), 400

        def _opt_list(key: str) -> Optional[list[str]]:
            if key not in body or body[key] is None:
                return None
            raw = body[key]
            if isinstance(raw, str) and not raw.strip():
                return None
            return _parse_string_list(raw)

        final_urls = _opt_list("final_urls")
        if final_urls is None and body.get("final_url"):
            u = str(body.get("final_url") or "").strip()
            if u:
                final_urls = [u]

        path1 = str(body["path1"]).strip() if "path1" in body and body["path1"] is not None else None
        path2 = str(body["path2"]).strip() if "path2" in body and body["path2"] is not None else None
        status = str(body["status"]).strip() if "status" in body and body["status"] is not None else None
        business_name = (
            str(body["business_name"]).strip()
            if "business_name" in body and body["business_name"] is not None
            else None
        )

        headlines = _opt_list("headlines")
        long_headlines = _opt_list("long_headlines")
        descriptions = _opt_list("descriptions")
        remove_asset_group_asset_resource_names = _opt_list("remove_asset_group_asset_resource_names")
        search_themes = _opt_list("search_themes")
        remove_signal_resource_names = _opt_list("remove_signal_resource_names")

        try:
            final_url_expansion = _parse_optional_bool(body.get("final_url_expansion"), None)
            text_asset_automation = _parse_optional_bool(body.get("text_asset_automation"), None)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400

        try:
            client = build_google_ads_client_for_mcc(mcc_id)
            result = update_pmax_asset_group(
                client,
                cid,
                asset_group_id,
                final_urls=final_urls,
                path1=path1,
                path2=path2,
                status=status,
                business_name=business_name,
                headlines=headlines,
                long_headlines=long_headlines,
                descriptions=descriptions,
                remove_asset_group_asset_resource_names=remove_asset_group_asset_resource_names,
                search_themes=search_themes,
                remove_signal_resource_names=remove_signal_resource_names,
                final_url_expansion=final_url_expansion,
                text_asset_automation=text_asset_automation,
            )
            return jsonify(
                {
                    "ok": True,
                    "mcc_customer_id": mcc_id,
                    "mcc_resolved_via": mcc_resolved_via,
                    "customer_id": cid,
                    "result": result,
                }
            )
        except GoogleAdsHelperError as e:
            return jsonify({"ok": False, "error": str(e)}), 502

    app.register_blueprint(bp)
