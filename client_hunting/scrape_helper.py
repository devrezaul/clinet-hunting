"""Standalone subprocess helper for Facebook Ad Library scraping.

Follows product_research stage2.py pattern exactly:
- Synchronous Playwright, browser per niche
- 100 max scroll iterations, 800ms wait, 4-stall detection
- ``div.xh8yej3`` card selector, store-like URL CTA filter
- Process-level memory isolation — when this script exits, the OS
  reclaims all Chromium / Playwright memory.

Usage::

    python scrape_helper.py --niche "fashion" --country US \\
        --url "https://..." --max-cards 3000

Outputs a JSON array of store dicts to stdout. Logs to stderr.
Exits 0 on success (even if no stores found), 1 on fatal error.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys

from playwright.sync_api import sync_playwright

# Ensure the repository root (parent of client_hunting/) is importable when
# this helper is executed as a subprocess: python scrape_helper.py ...
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from client_hunting.scraper import FacebookScraper

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] scrape_helper: %(message)s",
)
logger = logging.getLogger("scrape_helper")

CARD_SELECTOR = "div.xh8yej3"
# Tunable via env; defaults are generous to capture large Ad Library result sets.
MAX_SCROLLS = int(os.getenv("FB_SCRAPE_MAX_SCROLLS", "800"))
SCROLL_WAIT_MS = int(os.getenv("FB_SCRAPE_SCROLL_WAIT_MS", "1500"))
STALL_LIMIT = int(os.getenv("FB_SCRAPE_STALL_LIMIT", "20"))
SCROLL_DEADLINE_S = int(os.getenv("FB_SCRAPE_DEADLINE_S", "1200"))
CLICK_SEE_MORE = os.getenv("FB_SCRAPE_CLICK_SEE_MORE", "true").lower() in ("true", "1", "yes")

# Lightweight count of real ad cards (for stall detection). Counts
# div.xh8yej3 elements that look like actual ad cards, not generic wrappers.
_COUNT_REAL_CARDS_JS = r"""() => {
    const cards = document.querySelectorAll('div.xh8yej3');
    let n = 0;
    for (const card of cards) {
        const text = card.innerText || '';
        const hasLibraryId = text.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(text);
        if (!hasLibraryId) continue;
        if (text.includes('ads use this creative') || text.includes('See summary details')) continue;
        // Avoid counting parent wrappers that contain nested ad cards.
        let hasNestedAd = false;
        for (const child of card.querySelectorAll('div.xh8yej3')) {
            const ct = child.innerText || '';
            const childHasId = ct.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(ct);
            if (childHasId && !ct.includes('ads use this creative') && !ct.includes('See summary details')) { hasNestedAd = true; break; }
        }
        if (hasNestedAd) continue;
        n++;
    }
    return n;
}"""

# Diagnostics: why real cards did/didn't produce store candidates.
_DIAGNOSE_JS = r"""() => {
    const cards = document.querySelectorAll('div.xh8yej3');
    let real = 0, withCta = 0, noCta = 0, noFb = 0, nested = 0, nonAd = 0;
    let anchors = 0, anchorsLphp = 0, anchorsExt = 0, anchorsFb = 0;
    for (const card of cards) {
        const text = card.innerText || '';
        const hasLibraryId = text.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(text);
        if (!hasLibraryId) { nonAd++; continue; }
        if (text.includes('ads use this creative') || text.includes('See summary details')) { nonAd++; continue; }
        let hasNestedAd = false;
        for (const child of card.querySelectorAll('div.xh8yej3')) {
            const ct = child.innerText || '';
            const childHasId = ct.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(ct);
            if (childHasId && !ct.includes('ads use this creative') && !ct.includes('See summary details')) { hasNestedAd = true; break; }
        }
        if (hasNestedAd) { nested++; continue; }
        real++;
        let ctas = 0, fb = false;
        const roots = [card];
        let p = card.parentElement;
        for (let i = 0; i < 3 && p; i++) { roots.push(p); p = p.parentElement; }
        const seenA = new Set();
        for (const root of roots) {
            for (const a of root.querySelectorAll('a[href]')) {
                if (seenA.has(a)) continue;
                seenA.add(a);
                const h = a.getAttribute('href') || '';
                if (!h || h.startsWith('#') || h.startsWith('javascript:')) continue;
                anchors++;
                if (h.includes('/ads/library')) continue;
                if (h.includes('l.facebook.com/l.php') || h.includes('l.php?u=')) { ctas++; anchorsLphp++; continue; }
                try {
                    const u = new URL(h, location.href);
                    if (u.hostname.includes('facebook.com') || u.hostname.includes('fb.com')) {
                        anchorsFb++;
                        if (!h.includes('l.php')) fb = true;
                    } else {
                        ctas++; anchorsExt++;
                    }
                } catch(e) {}
            }
            if (ctas > 0 && fb) break;
        }
        if (ctas > 0) withCta++; else noCta++;
        if (!fb) noFb++;
    }
    return {real, withCta, noCta, noFb, nested, nonAd, raw: cards.length, anchors, anchorsLphp, anchorsExt, anchorsFb};
}"""

# Click "See more results" / similar FB Ad Library load-more controls.
_CLICK_SEE_MORE_JS = r"""() => {
    const needles = ['see more results', 'see more', 'view more results', 'view more', 'see all', 'more results'];
    const clickables = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], a[role="button"], a[role="link"], button, [role="button"]'));
    const candidates = [];
    for (const el of clickables) {
        const t = (el.innerText || el.textContent || '').trim().toLowerCase().replace(/\s+/g, ' ');
        if (!t) continue;
        const matched = needles.some(n => t === n || t.includes(n));
        if (!matched) continue;
        // Avoid ad creative CTAs like "click to see more👉" inside cards.
        if (t.includes('click to see more')) continue;
        const r = el.getBoundingClientRect();
        if (r.width <= 0 || r.height <= 0) continue;
        const visible = r.bottom > 0 && r.top < window.innerHeight;
        const area = r.width * r.height;
        candidates.push({el, t, visible, area, y: r.y, w: r.width, h: r.height});
    }
    // Prefer exact/clean "see more results" then visible large buttons.
    candidates.sort((a,b) => {
        const score = (c) => (c.t === 'see more results' ? 1000 : 0)
            + (c.t === 'see more' ? 800 : 0)
            + (c.visible ? 200 : 0)
            + Math.min(c.area / 1000, 100);
        return score(b) - score(a);
    });
    const pick = candidates[0];
    if (!pick) return null;
    try { pick.el.scrollIntoView({block: 'center'}); } catch(e) {}
    pick.el.click();
    return pick.t.slice(0, 60);
}"""

_END_OF_RESULTS_JS = r"""() => {
    const t = (document.body?.innerText || '').toLowerCase();
    return t.includes('end of results') || t.includes('no more results');
}"""

# Extracts (fb_url, cta_urls) pairs from loaded ad cards. Kept as a single
# source of truth so a retry after "execution context destroyed" reuses it.
_EXTRACT_CARD_JS = r"""() => {
    const results = [];

    function extractUrl(href) {
        if (!href) return null;
        if (href.includes('l.facebook.com/l.php') || href.includes('l.php?u=')) {
            const m = href.match(/[?&]u=([^&]+)/);
            if (m) try { return decodeURIComponent(m[1]); } catch(e) {}
        }
        return href;
    }

    function collectRoots(card) {
        const roots = [card];
        let p = card.parentElement;
        for (let i = 0; i < 3 && p; i++) { roots.push(p); p = p.parentElement; }
        return roots;
    }

    function getCtaUrls(card) {
        const urls = [];
        const seenUrls = new Set();
        const seenA = new Set();
        for (const root of collectRoots(card)) {
            for (const a of root.querySelectorAll('a[href]')) {
                if (seenA.has(a)) continue;
                seenA.add(a);
                let h = a.getAttribute('href');
                if (!h || h.startsWith('#') || h.startsWith('javascript:')) continue;
                if (h.includes('/ads/library')) continue;
                let real = extractUrl(h);
                if (!real) continue;
                try {
                    const u = new URL(real);
                    if (u.hostname.includes('facebook.com') || u.hostname.includes('fb.com')) continue;
                } catch(e) { continue; }
                if (seenUrls.has(real)) continue;
                seenUrls.add(real);
                urls.push(real);
            }
            if (urls.length > 0) break;
        }
        return urls;
    }

    function getFbPageUrl(card) {
        const seenA = new Set();
        for (const root of collectRoots(card)) {
            for (const a of root.querySelectorAll('a[href]')) {
                if (seenA.has(a)) continue;
                seenA.add(a);
                const h = a.getAttribute('href');
                if (h && (h.includes('facebook.com/') || h.includes('fb.com/')) && !h.includes('/ads/library') && !h.includes('l.php')) {
                    try {
                        const u = new URL(h);
                        if (u.hostname.includes('facebook.com') || u.hostname.includes('fb.com')) return u.origin + (u.pathname.endsWith('/') ? u.pathname.slice(0, -1) : u.pathname);
                    } catch(e) {}
                }
            }
        }
        return null;
    }

    const cards = document.querySelectorAll('div.xh8yej3');
    for (const card of cards) {
        const text = card.innerText || '';
        const hasLibraryId = text.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(text);
        if (!hasLibraryId) continue;
        if (text.includes('ads use this creative') || text.includes('See summary details')) continue;
        let hasNestedAd = false;
        for (const child of card.querySelectorAll('div.xh8yej3')) {
            const ct = child.innerText || '';
            const childHasId = ct.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(ct);
            if (childHasId && !ct.includes('ads use this creative') && !ct.includes('See summary details')) { hasNestedAd = true; break; }
        }
        if (hasNestedAd) continue;
        const ctaUrls = getCtaUrls(card);
        if (ctaUrls.length === 0) continue;
        const fbUrl = getFbPageUrl(card);
        if (fbUrl) {
            results.push({ fb_url: fbUrl, cta_urls: ctaUrls });
        }
    }
    return results;
}"""


def _handle_route(route):
    try:
        if route.request.resource_type in {"image", "media", "font"}:
            route.abort()
        else:
            route.continue_()
    except Exception:
        pass


def _first_store_url(cta_urls: list[str]) -> str:
    """Return the first CTA that looks like a store URL (query/fragment stripped).

    Card CTA URLs come in many formats (the extraction JS unwraps
    ``l.facebook.com/l.php`` redirects). Accepted store paths are Shopify
    ``/products/``, ``/collections/`` and ``/pages/``; junk filtering (app
    markets, attribution trackers, social platforms, short-drama/novel
    landers) lives in :meth:`FacebookScraper._is_valid_store_url`.

    Returns ``""`` when no CTA qualifies.
    """
    for cta in cta_urls:
        clean = cta.split("?")[0].split("#")[0]
        if FacebookScraper._is_valid_store_url(clean):
            return clean
    return ""


def scrape(niche: str, country: str, url: str, max_cards: int) -> list[dict]:
    stores: list[dict] = []

    with sync_playwright() as pw:
        executable_path = os.getenv("PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH") or None
        launch_kwargs = {
            "headless": os.getenv("HEADLESS", "true").lower() not in ("false", "0", "no"),
            "args": ["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
        }
        if executable_path:
            launch_kwargs["executable_path"] = executable_path
        browser = pw.chromium.launch(**launch_kwargs)
        context = browser.new_context(
            viewport={"width": 1920, "height": 1080},
            locale="en-US",
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
        )
        context.route("**/*", _handle_route)
        context.set_default_timeout(30000)
        page = context.new_page()
        page.set_default_timeout(30000)

        success = False
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(1500)
            try:
                page.wait_for_load_state("networkidle", timeout=15000)
            except Exception:
                pass

            for _ in range(5):
                ok = page.evaluate("() => document && document.body !== null")
                if ok:
                    break
                page.wait_for_timeout(3000)

            if not page.evaluate("() => document && document.body !== null"):
                raise Exception("Page failed to load (null body)")

            page.wait_for_timeout(3000)

            def reload_page() -> None:
                page.goto(url, wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(3000)

            import time as _time
            deadline = (_time.monotonic() + SCROLL_DEADLINE_S) if SCROLL_DEADLINE_S > 0 else None

            def _safe_eval(js: str, *, default=None, label: str = "eval"):
                try:
                    return page.evaluate(js)
                except Exception as e:
                    logger.warning("%s failed: %s", label, e)
                    return default

            def _count_cards() -> int:
                val = _safe_eval(_COUNT_REAL_CARDS_JS, default=None, label="count_real_cards")
                if val is None:
                    # Fallback to generic selector count if JS fails
                    val = _safe_eval(f"() => document.querySelectorAll('{CARD_SELECTOR}').length", default=None, label="count_selector")
                if val is None:
                    raise RuntimeError("card count evaluate failed")
                return int(val or 0)

            def _diagnose() -> dict:
                d = _safe_eval(_DIAGNOSE_JS, default={}, label="diagnose")
                if not isinstance(d, dict):
                    d = {}
                # Add page clues (login wall / error state) to explain zero-growth cases.
                try:
                    page_clues = page.evaluate("""() => {
                        const t = (document.body?.innerText || '').toLowerCase();
                        return {
                            title: document.title || '',
                            url: location.href || '',
                            body_len: (document.body?.innerText || '').length,
                            login_wall: t.includes('log in to see more') || t.includes('log in to continue') || t.includes('create new account') || t.includes('join facebook'),
                            login_text: t.includes('log in') || t.includes('login'),
                            checkpoint: t.includes('confirm your identity') || t.includes('we suspended'),
                            something_wrong: t.includes('something went wrong'),
                            see_more_results_text: t.includes('see more results'),
                            end_of_results: t.includes('end of results') || t.includes('no more results'),
                        };
                    }""")
                    if isinstance(page_clues, dict):
                        d.update(page_clues)
                except Exception:
                    pass
                return d

            def _count_see_more() -> int:
                v = _safe_eval(r"""() => Array.from(document.querySelectorAll('div[role=\"button\"],span[role=\"button\"],a[role=\"button\"],a[role=\"link\"],button,[role=\"button\"]')).filter(el=>{const t=(el.innerText||el.textContent||'').trim().toLowerCase(); if(!t) return false; if(t.includes('click to see more')) return false; return t==='see more'||t==='see more results'||t.includes('see more results')||t.includes('view more results');}).length""", default=0, label='count_see_more')
                try:
                    return int(v or 0)
                except Exception:
                    return 0

            def _click_see_more() -> str | None:
                if not CLICK_SEE_MORE:
                    return None
                # Prefer Playwright locator click (real pointer events) over JS .click().
                candidates = [
                    ("role=button name=see more results", page.get_by_role("button", name=re.compile(r"^see more results$", re.I))),
                    ("role=button name=see more", page.get_by_role("button", name=re.compile(r"^see more$", re.I))),
                    ("text=See more results", page.locator("text=See more results")),
                ]
                for label, loc in candidates:
                    try:
                        n = loc.count()
                    except Exception:
                        continue
                    for i in range(min(n, 5)):
                        try:
                            item = loc.nth(i)
                            box = item.bounding_box()
                            if not box or box.get("width", 0) <= 0 or box.get("height", 0) <= 0:
                                continue
                            txt = ""
                            try:
                                txt = (item.inner_text(timeout=1000) or "").strip().lower()
                            except Exception:
                                pass
                            if "click to see more" in txt:
                                continue
                            item.scroll_into_view_if_needed(timeout=3000)
                            try:
                                item.click(timeout=3000)
                            except Exception:
                                page.mouse.click(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
                            return f"{txt or label} (locator)"
                        except Exception:
                            continue

                clicked = _safe_eval(_CLICK_SEE_MORE_JS, default=None, label="click_see_more")
                return str(clicked) if clicked else None

            try:
                count = _count_cards()
            except Exception:
                count = 0
            prev_count = count
            stall_count = 0
            last_growth_at = _time.monotonic()
            logger.info("Scroll start niche=%s target=%s max_scrolls=%s stall_limit=%s deadline_s=%s wait_ms=%s", niche, max_cards, MAX_SCROLLS, STALL_LIMIT, SCROLL_DEADLINE_S, SCROLL_WAIT_MS)

            for scroll_step in range(MAX_SCROLLS):
                if deadline is not None and _time.monotonic() >= deadline:
                    logger.info("Scroll deadline reached at %d real cards", count)
                    break
                if count >= max_cards:
                    logger.info("Card cap reached (%d >= %d)", count, max_cards)
                    break
                if scroll_step % 10 == 0:
                    try:
                        body_len = int(page.evaluate("() => (document.body?.innerText||'').length") or 0)
                    except Exception:
                        body_len = -1
                    logger.info("Scroll tick %d: current real_cards=%d see_more_buttons=%d body_len=%d", scroll_step + 1, count, _count_see_more(), body_len)
                _safe_eval("() => window.scrollTo(0, document.body.scrollHeight)", default=None, label="scroll")
                try:
                    page.keyboard.press('End')
                except Exception:
                    pass
                try:
                    page.mouse.wheel(0, 2500)
                except Exception:
                    pass

                clicked = _click_see_more()
                if clicked:
                    logger.info("Clicked load-more control: %r (scroll_step=%d real_cards=%d)", clicked, scroll_step + 1, count)
                    # Wait for new cards to render after click.
                    grew = False
                    for _ in range(10):
                        try:
                            page.wait_for_timeout(1000)
                        except Exception:
                            break
                        try:
                            new_count = _count_cards()
                        except Exception:
                            new_count = count
                        if new_count > count:
                            logger.info("Cards grew after click: %d -> %d", count, new_count)
                            count = new_count
                            prev_count = count
                            stall_count = 0
                            last_growth_at = _time.monotonic()
                            grew = True
                            break
                    if not grew:
                        # capture a small clue for debugging
                        try:
                            clue = page.evaluate("""() => {
                                const t=(document.body?.innerText||'').toLowerCase();
                                return {
                                    login_wall: t.includes('log in to see more') || t.includes('log in to continue') || t.includes('create new account') || t.includes('join facebook'),
                                    login_text: t.includes('log in') || t.includes('login'),
                                    something_wrong: t.includes('something went wrong'),
                                    see_more: t.includes('see more results'),
                                    end: t.includes('end of results'),
                                    body_len: (document.body?.innerText||'').length,
                                };
                            }""")
                        except Exception:
                            clue = {}
                        logger.info("No growth after click %r (still %d). clue=%s", clicked, count, clue)
                try:
                    page.wait_for_timeout(SCROLL_WAIT_MS)
                except Exception:
                    pass
                # periodic small wait to let lazy render settle on heavy pages
                if scroll_step % 25 == 0 and scroll_step > 0:
                    try:
                        page.wait_for_timeout(1000)
                    except Exception:
                        pass

                try:
                    count = _count_cards()
                except Exception:
                    logger.warning(
                        "Scroll %d: execution context lost — reloading page",
                        scroll_step + 1,
                    )
                    try:
                        reload_page()
                        count = _count_cards()
                    except Exception:
                        logger.warning("Scroll %d: reload failed — stopping scroll", scroll_step + 1)
                        break

                if count > prev_count:
                    logger.info(
                        "Scroll %d: real_cards=%d (+%d)%s",
                        scroll_step + 1, count, count - prev_count,
                        f" clicked={clicked!r}" if clicked else "",
                    )
                    stall_count = 0
                    last_growth_at = _time.monotonic()
                else:
                    stall_count += 1
                    # On stalls, try one extra see-more click before giving up.
                    if stall_count in (3, 7, 12, STALL_LIMIT - 1):
                        extra = _click_see_more()
                        if extra:
                            logger.info("Scroll %d: stall=%d at %d cards; clicked %r", scroll_step + 1, stall_count, count, extra)
                            page.wait_for_timeout(2000)
                            try:
                                new_count = _count_cards()
                            except Exception:
                                new_count = count
                            if new_count > count:
                                logger.info("Scroll %d: real_cards=%d (+%d) after click", scroll_step + 1, new_count, new_count - count)
                                count = new_count
                                stall_count = 0
                                last_growth_at = _time.monotonic()
                if stall_count >= STALL_LIMIT:
                    diag = _diagnose()
                    end_of_results = bool(_safe_eval(_END_OF_RESULTS_JS, default=False, label="end_of_results"))
                    logger.info("Stall limit reached at %d real cards (last_growth_%ds_ago end_of_results=%s) diag=%s", count, int(_time.monotonic() - last_growth_at), end_of_results, diag)
                    if end_of_results or (not CLICK_SEE_MORE):
                        break
                    # If FB is showing a login wall / checkpoint, more clicks won't load results.
                    if isinstance(diag, dict) and (diag.get("login_wall") or diag.get("checkpoint") or diag.get("something_wrong")):
                        logger.warning("Stopping: FB page indicates login_wall/checkpoint/error (no more guest results). diag=%s", {k: diag.get(k) for k in ("login_wall","login_text","checkpoint","something_wrong","body_len","title")})
                        break
                    # GH runners / guest sessions can be pagination-gated by FB: clicks succeed but no new cards ever render.
                    if stall_count >= STALL_LIMIT + 5:
                        logger.warning("Stopping: no new cards after repeated See more clicks; likely FB guest/datacenter pagination limit (not a selector bug). count=%d last_growth_%ds_ago diag_keys=%s", count, int(_time.monotonic() - last_growth_at), {k: diag.get(k) for k in ("login_wall","login_text","checkpoint","something_wrong","see_more_results_text","end_of_results","body_len") } if isinstance(diag, dict) else {})
                        break
                    # FB sometimes pauses lazy loading; do a few hard recovery attempts before giving up.
                    if stall_count >= STALL_LIMIT + 15:
                        logger.info("Stopping after extended stall at %d real cards", count)
                        break
                    if stall_count % 5 == 0:
                        try:
                            page.mouse.wheel(0, -1200)
                            page.wait_for_timeout(500)
                            page.mouse.wheel(0, 2400)
                            page.keyboard.press('End')
                            page.wait_for_timeout(1200)
                            extra = _click_see_more()
                            if extra:
                                logger.info("Recovery click after stall: %r", extra)
                                page.wait_for_timeout(2000)
                        except Exception:
                            pass
                        try:
                            new_count = _count_cards()
                        except Exception:
                            new_count = count
                        if new_count > count:
                            logger.info("Recovered after stall: real_cards=%d (+%d)", new_count, new_count - count)
                            count = new_count
                            prev_count = count
                            stall_count = 0
                            last_growth_at = _time.monotonic()
                            continue
                    # keep looping (don't mark growth, but don't break yet)
                    prev_count = count
                    continue
                prev_count = count

            diag = _diagnose()
            logger.info("Loaded %d real cards for niche=%s diag=%s", count, niche, diag)

            raw_fb_urls = []
            try:
                raw_fb_urls = page.evaluate(_EXTRACT_CARD_JS)
            except Exception as first_exc:
                msg = str(first_exc)
                context_lost = "Execution context was destroyed" in msg or "Target closed" in msg or "navigation" in msg.lower()
                if not context_lost:
                    logger.exception("Card extraction JS failed: %s", first_exc)
                    raise
                # Execution context destroyed (page navigated away) — reload once and retry.
                logger.warning("Card extraction lost execution context — reloading once: %s", first_exc)
                try:
                    reload_page()
                    raw_fb_urls = page.evaluate(_EXTRACT_CARD_JS)
                except Exception as exc:
                    logger.exception("Card extraction failed after reload: %s", exc)
                    raise

            logger.info("Extracted %d raw card pairs", len(raw_fb_urls))

            seen_pages: dict[str, dict] = {}
            reject = {"no_store_url": 0, "invalid_store_url": 0, "no_store_root": 0, "no_fb_page": 0, "duplicate_fb_page": 0}
            samples_no_store = []
            for raw in raw_fb_urls:
                fb_url = raw.get("fb_url", "")
                cta_urls = raw.get("cta_urls", [])

                # First store-like CTA (/products/, /collections/, /pages/) with junk filtered out
                store_url = _first_store_url(cta_urls)
                if not store_url:
                    reject["no_store_url"] += 1
                    if len(samples_no_store) < 5:
                        samples_no_store.append(cta_urls[:3])
                    continue

                actual_url = FacebookScraper._resolve_facebook_redirect(store_url)
                if not FacebookScraper._is_valid_store_url(actual_url):
                    reject["invalid_store_url"] += 1
                    continue

                store_root = FacebookScraper._strip_to_root_domain(actual_url)
                if not store_root:
                    reject["no_store_root"] += 1
                    continue

                fb_page = FacebookScraper._canonical_fb_page_url(fb_url)
                if not fb_page or "facebook.com" not in fb_page:
                    reject["no_fb_page"] += 1
                    continue

                if fb_page not in seen_pages:
                    seen_pages[fb_page] = {
                        "fb_page_url": fb_page,
                        "store_root_url": store_root,
                        "niche": niche,
                        "country": country,
                    }
                else:
                    reject["duplicate_fb_page"] += 1

            stores = list(seen_pages.values())
            if samples_no_store:
                logger.info("Sample rejected CTA URLs (no_store_url): %s", samples_no_store)
            logger.info("After filtering: %d unique stores (rejects=%s)", len(stores), reject)
            success = True

        except Exception as exc:
            logger.exception("Scrape failed: %s", exc)
            raise

        finally:
            context.close()
            browser.close()

    return stores


def main():
    parser = argparse.ArgumentParser(
        description="Scrape Facebook Ad Library for store URLs (subprocess helper)",
    )
    parser.add_argument("--niche", required=True)
    parser.add_argument("--country", required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--max-cards", type=int, default=3000)
    args = parser.parse_args()

    try:
        stores = scrape(
            niche=args.niche,
            country=args.country,
            url=args.url,
            max_cards=args.max_cards,
        )
        json.dump(stores, sys.stdout, indent=2)
        sys.stdout.flush()
    except Exception:
        logger.exception("Fatal error in scrape_helper")
        json.dump([], sys.stdout)
        sys.stdout.flush()
        sys.exit(1)


if __name__ == "__main__":
    main()
