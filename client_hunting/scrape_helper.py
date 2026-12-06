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
    const needles = ['see more results', 'see more', 'view more results', 'view more'];
    const clickables = Array.from(document.querySelectorAll('div[role="button"], span[role="button"], button, a[role="link"]'));
    for (const el of clickables) {
        const t = (el.innerText || el.textContent || '').trim().toLowerCase();
        if (!t) continue;
        if (needles.some(n => t === n || t.includes(n))) {
            const r = el.getBoundingClientRect();
            if (r.width <= 0 || r.height <= 0) continue;
            el.click();
            return t.slice(0, 60);
        }
    }
    return null;
}"""

# Extracts (fb_url, cta_urls) pairs from loaded ad cards. Kept as a single
# source of truth so a retry after "execution context destroyed" reuses it.
_EXTRACT_CARD_JS = r"""() => {
    const results = [];
    const seen = new Set();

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
        if (fbUrl && !seen.has(fbUrl)) {
            seen.add(fbUrl);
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
        browser = pw.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
        )
        context = browser.new_context(
            viewport={"width": 1920, "height": 1080},
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/125.0.0.0 Safari/537.36"
            ),
        )
        context.route("**/*", _handle_route)
        page = context.new_page()

        success = False
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(1500)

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
            deadline = _time.monotonic() + max(30, SCROLL_DEADLINE_S)

            def _count_cards() -> int:
                try:
                    return int(page.evaluate(_COUNT_REAL_CARDS_JS) or 0)
                except Exception:
                    # Fallback to generic selector count if JS fails
                    try:
                        return int(page.evaluate(f"document.querySelectorAll('{CARD_SELECTOR}').length") or 0)
                    except Exception:
                        raise

            def _diagnose() -> dict:
                try:
                    d = page.evaluate(_DIAGNOSE_JS)
                    return d if isinstance(d, dict) else {}
                except Exception:
                    return {}

            def _click_see_more() -> str | None:
                if not CLICK_SEE_MORE:
                    return None
                try:
                    clicked = page.evaluate(_CLICK_SEE_MORE_JS)
                    return str(clicked) if clicked else None
                except Exception:
                    return None

            try:
                count = _count_cards()
            except Exception:
                count = 0
            prev_count = count
            stall_count = 0
            last_growth_at = _time.monotonic()
            logger.info("Scroll start niche=%s target=%s max_scrolls=%s stall_limit=%s deadline_s=%s wait_ms=%s", niche, max_cards, MAX_SCROLLS, STALL_LIMIT, SCROLL_DEADLINE_S, SCROLL_WAIT_MS)

            for scroll_step in range(MAX_SCROLLS):
                if _time.monotonic() >= deadline:
                    logger.info("Scroll deadline reached at %d real cards after %ds", count, int(_time.monotonic() - (deadline - max(30, SCROLL_DEADLINE_S))))
                    break
                if count >= max_cards:
                    logger.info("Card cap reached (%d >= %d)", count, max_cards)
                    break
                try:
                    # Scroll both window and last real ad card into view; also nudge with End key.
                    page.evaluate(r"""() => {
                        window.scrollTo(0, document.body.scrollHeight);
                        const cards = Array.from(document.querySelectorAll('div.xh8yej3'));
                        for (let i = cards.length - 1; i >= 0; i--) {
                            const t = cards[i].innerText || '';
                            const hasId = t.includes('Library ID') || /Library ID\s*[:#]?\s*\d+/.test(t);
                            if (hasId && !t.includes('ads use this creative') && !t.includes('See summary details')) {
                                cards[i].scrollIntoView({block: 'end'});
                                break;
                            }
                        }
                    }""")
                    try:
                        page.keyboard.press('End')
                    except Exception:
                        pass
                except Exception:
                    pass

                clicked = _click_see_more()
                page.wait_for_timeout(SCROLL_WAIT_MS)
                if clicked:
                    # Give FB time to render newly loaded results after clicking.
                    page.wait_for_timeout(1500)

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
                    logger.info("Stall limit reached at %d real cards (last_growth_%ds_ago) diag=%s", count, int(_time.monotonic() - last_growth_at), diag)
                    break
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
            for raw in raw_fb_urls:
                fb_url = raw.get("fb_url", "")
                cta_urls = raw.get("cta_urls", [])

                # First store-like CTA (/products/, /collections/, /pages/) with junk filtered out
                store_url = _first_store_url(cta_urls)
                if not store_url:
                    reject["no_store_url"] += 1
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
